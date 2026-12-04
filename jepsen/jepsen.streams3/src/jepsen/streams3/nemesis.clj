(ns jepsen.streams3.nemesis
  "Fault injection: network partitions plus the storage-tier and writer-fencing
  faults that are the whole point of testing this plugin. Currently:

    partition   - network partition (random halves)
    s3-outage   - cut the broker->MinIO link (disable the Toxiproxy proxy):
                  exercises 'write availability never blocks on S3', uploads
                  falling behind, replica manifest staleness, and reads of
                  already-tiered data failing then recovering
    s3-latency  - a Toxiproxy latency toxic on the S3 link: uploads fall behind
                  and manifests age while writes continue
    leader-move - relocate every stream's leader to a replica mid-upload: the
                  writer (and uploader) moves and the stream epoch bumps, fencing
                  the deposed writer (its straggler uploads must be rejected on an
                  epoch conflict, never overwrite the new leader's data)
    member-churn- permanently remove a replica from a random stream each tick, so
                  an osiris member departs its node for good mid-sync: a sync that
                  races the teardown has no re-registration to reclaim it, the
                  condition the manifest-replica sync-context guard protects
                  against (a contextless cache row). Unlike leader-move, which
                  restarts members in place on the same node set, this leaves a
                  member gone so an orphan is visible at the replica checker's
                  end-of-run snapshot
    split-commit- give a stream's leader a Khepri majority but not a commit
                  majority, write to it, then kill it so that a follower is
                  elected: a manifest persisted past the commit offset leaves
                  the remote tier ahead of the new leader's log

  Still stubbed (see bottom): force-trim (needs the bounded-durability
  checker)."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen [control :as c]
                    [nemesis :as nemesis]
                    [generator :as gen]
                    [net :as net]
                    [util :as util]]
            [jepsen.streams3.db :as db])
  (:import (java.net URI)
           (java.net.http HttpClient
                          HttpRequest
                          HttpRequest$BodyPublishers
                          HttpResponse$BodyHandlers)))

(defn faults
  "The set of enabled faults, parsed from the --faults option."
  [opts]
  (set (remove str/blank? (str/split (or (:faults opts) "") #","))))

(defn restarts-writers?
  "Whether an enabled fault restarts stream writers, so that producers recover
  and re-publish their unconfirmed messages: leader-move moves leaders,
  member-churn's delete_replica restarts every member, and split-commit kills a
  leader."
  [opts]
  (boolean (some #{"leader-move" "member-churn" "split-commit"} (faults opts))))

;; ---------------------------------------------------------------------------
;; Toxiproxy admin API (reached from the control node at toxiproxy:8474)
;; ---------------------------------------------------------------------------

(def ^:private toxiproxy-base "http://toxiproxy:8474")

;; The S3 proxy as declared in docker/toxiproxy.json; re-sent in full when
;; toggling `enabled`.
(def ^:private s3-proxy
  {:name "s3" :listen "0.0.0.0:443" :upstream "minio:443"})

(defn- json [m]
  (str "{" (str/join "," (map (fn [[k v]]
                                (str \" (name k) "\":"
                                     (cond (string? v) (str \" v \")
                                           (map? v) (json v)
                                           :else v)))
                              m)) "}"))

(defn- toxiproxy! [method path body]
  (let [b (-> (HttpRequest/newBuilder (URI/create (str toxiproxy-base path)))
              (.header "Content-Type" "application/json"))
        req (-> (case method
                  :post   (.POST b (HttpRequest$BodyPublishers/ofString (or body "")))
                  :delete (.DELETE b)
                  :get    (.GET b))
                (.build))
        resp (.send (HttpClient/newHttpClient) req (HttpResponse$BodyHandlers/ofString))]
    {:status (.statusCode resp) :body (.body resp)}))

;; Toxiproxy answers 2xx on success, 404 for a missing proxy/toxic, and 409 when
;; a toxic already exists. A silent no-op (misnamed proxy, 404/409) would inject
;; nothing yet leave the run green, so assert the status and fail loudly. Removes
;; tolerate 404 (deleting an absent toxic is a harmless idempotent heal).
(defn- toxiproxy-checked! [resp what allow-404?]
  (let [status (:status resp)]
    (when-not (or (<= 200 status 299) (and allow-404? (= status 404)))
      (throw (ex-info (str "Toxiproxy " what " returned unexpected status " status)
                      {:what what :status status :body (:body resp)}))))
  resp)

(defn- set-s3-enabled! [enabled?]
  (toxiproxy! :post "/proxies/s3" (json (assoc s3-proxy :enabled enabled?))))

(defn- add-s3-latency! [ms jitter]
  (toxiproxy! :post "/proxies/s3/toxics"
              (json {:name "s3-latency" :type "latency" :stream "downstream"
                     :attributes {:latency ms :jitter jitter}})))

(defn- remove-s3-latency! []
  (toxiproxy! :delete "/proxies/s3/toxics/s3-latency" nil))

;; ---------------------------------------------------------------------------
;; Nemeses
;; ---------------------------------------------------------------------------

(defn s3-nemesis
  "Drives S3 faults through Toxiproxy. teardown! restores the link."
  []
  (reify nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ _test op]
      (assoc op :value
             (case (:f op)
               :start-s3-outage  (do (info "S3 outage: disabling proxy")
                                     (toxiproxy-checked! (set-s3-enabled! false) "disable s3 proxy" false))
               :stop-s3-outage   (do (info "S3 outage: re-enabling proxy")
                                     (toxiproxy-checked! (set-s3-enabled! true) "enable s3 proxy" false))
               :start-s3-latency (do (info "S3 latency: adding toxic")
                                     (toxiproxy-checked! (add-s3-latency! 2000 1000) "add s3 latency" false))
               :stop-s3-latency  (do (info "S3 latency: removing toxic")
                                     (toxiproxy-checked! (remove-s3-latency!) "remove s3 latency" true)))))
    (teardown! [this _test]
      (try (set-s3-enabled! true) (catch Exception _))
      (try (remove-s3-latency!) (catch Exception _))
      this)))

(defn trim-nemesis
  "Not a fault, and not a recurring op: the delivery mechanism for a single
  final-read coverage step. The plugin already trims uploaded segments eagerly
  on its own — every manifest advance runs the same local_retention_fun — so
  this forces no trimming that would not otherwise happen. Its only job is to run
  one cluster-wide evaluate_local_retention after faults heal, so the final
  verification reads deterministically drain from the S3 tier instead of a local
  copy a quiet stream might still be holding. Driven by --final-read-tier s3 (see
  core.clj); never selectable via --faults."
  []
  (reify nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (c/on-nodes test (fn [_test node] (db/force-local-trim! node)))
      (assoc op :value :trimmed))
    (teardown! [this _test] this)))

(defn leader-move-nemesis
  "Not a network fault: gracefully relocates every jepsen stream's leader to a
  replica, moving the writer/uploader and bumping the stream epoch, which fences
  the deposed writer. Run on one node only (the stream coordinator is cluster-
  global), so each leadership transfer issues once rather than once per node."
  []
  (reify nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (c/on-nodes test [(first (:nodes test))]
                  (fn [_test node] (db/force-leader-move! node)))
      (assoc op :value :leaders-moved))
    (teardown! [this _test] this)))

(defn member-churn-nemesis
  "Not a network fault: permanently removes a replica from a random jepsen stream
  each tick, so an osiris member departs its node and does not return. A manifest
  sync that races the member's teardown then has no re-registration on that node
  to reclaim it — the condition the manifest-replica sync-context guard protects
  against (a contextless cache row). The member is deliberately never re-added:
  re-adding would re-register a context that reclaims (masks) an orphan before the
  replica checker's end-of-run snapshot. Deletes are bounded (a stream is churned
  only while it still has two or more replicas) so every stream keeps leader +
  >=1 replica and stays durable for the final read. Run on one node only (the
  coordinator is cluster-global)."
  []
  (reify nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (c/on-nodes test [(first (:nodes test))]
                  (fn [_test node] (db/force-member-churn! node)))
      (assoc op :value :member-churned))
    (teardown! [this _test] this)))

;; How long the split-commit nemesis waits for the isolated leader to upload and
;; persist the records it cannot commit.
(def ^:private split-commit-upload-wait-ms 30000)

;; How long the split-commit nemesis lets Khepri and the stream coordinator
;; elect leaders on the majority side after partitioning, before it writes.
(def ^:private split-commit-settle-ms 10000)

;; How long the split-commit nemesis waits for a follower to be elected after it
;; kills the leader.
(def ^:private split-commit-election-wait-ms 60000)

(defn- await-upload-past-commit
  "Polls `stream`'s offsets on its leader until the manifest covers offsets the
  writer has not committed, or the wait expires. Returns the last observation;
  a correct plugin never uploads past the commit offset, so it times out."
  [test leader stream]
  (let [deadline (+ (System/currentTimeMillis) split-commit-upload-wait-ms)]
    (loop []
      (let [obs (-> (c/on-nodes test [leader]
                                (fn [_test node] (db/leader-offsets node stream)))
                    (get leader))]
        (if (or (> (:manifest-next obs) (inc (:committed obs)))
                (> (System/currentTimeMillis) deadline))
          obs
          (do (Thread/sleep 1000) (recur)))))))

(defn- await-new-leader
  "Polls the topology on `node` until `stream` has a leader other than
  `old-leader`, or the wait expires. Returns the leader last seen."
  [test node stream old-leader]
  (let [deadline (+ (System/currentTimeMillis) split-commit-election-wait-ms)]
    (loop []
      (let [leader (->> (get (c/on-nodes test [node]
                                         (fn [_test n]
                                           (doall (util/meh (db/stream-topology n)))))
                             node)
                        (filter #(= stream (:stream %)))
                        first
                        :leader)]
        (if (or (and leader (not= leader old-leader))
                (> (System/currentTimeMillis) deadline))
          leader
          (do (Thread/sleep 1000) (recur)))))))

(defn- start-split-commit!
  "Picks a stream with three members and splits the cluster so that its leader
  keeps a Khepri majority (with the two non-members) while its followers are
  cut off. The leader can then persist a manifest but cannot commit. Records
  are written to it and its replica reader is restarted, so a plugin that
  uploads uncommitted chunks moves the manifest past the commit offset. The
  leader is then killed and the network healed, so one of the followers, which
  only has the committed prefix, is elected."
  [test victim]
  (let [primary (first (:nodes test))
        [topo committed] (get (c/on-nodes test [primary]
                                          (fn [_test node]
                                            [(doall (db/stream-topology node))
                                             (db/committed-offsets node)]))
                              primary)
        ;; The stream with the most data: its followers have trimmed tiered
        ;; segments, so data lost from the remote tier is not on any local log.
        cands   (->> topo
                     (filter #(= 2 (count (:replicas %))))
                     (sort-by #(get committed
                                    (parse-long (subs (:stream %) (count "jepsen-")))
                                    -1)
                              >))]
    (if (empty? cands)
      {:skipped "no stream with exactly three members"}
      (let [{:keys [stream leader replicas]} (first cands)
            majority (remove (set replicas) (:nodes test))]
        (info "split-commit:" stream "leader" leader "followers" replicas)
        (net/drop-all! test (nemesis/complete-grudge [majority replicas]))
        (Thread/sleep split-commit-settle-ms)
        ;; While commits are stalled the reader gets no offset notifications,
        ;; so restart it: a reader that starts up reads whatever is written.
        (c/on-nodes test [leader]
                    (fn [_test node]
                      (info "split-commit: wrote to"
                            (str/trim (db/write-on-leader! node stream 64)))
                      (Thread/sleep 1000)
                      (db/restart-replica-reader! node stream)))
        (let [obs (await-upload-past-commit test leader stream)]
          (info "split-commit:" stream "on" leader obs)
          (c/on-nodes test [leader] (fn [_test _node] (db/kill-broker!)))
          (net/heal! (:net test) test)
          (reset! victim leader)
          (let [new-leader (await-new-leader test (first replicas) stream leader)]
            (info "split-commit:" stream "new leader" new-leader)
            {:stream stream :leader leader :followers replicas :offsets obs
             :new-leader new-leader}))))))

(defn split-commit-nemesis
  "Separates a stream's commit majority from the Khepri majority (see
  start-split-commit!). Needs streams with fewer members than nodes, which
  --stream-cluster-size provides. The stop op restarts the killed leader."
  []
  (let [victim (atom nil)]
    (reify nemesis/Nemesis
      (setup! [this _test] this)
      (invoke! [_ test op]
        (assoc op :value
               (case (:f op)
                 :start-split-commit (start-split-commit! test victim)
                 :stop-split-commit
                 (do (net/heal! (:net test) test)
                     (when-let [node @victim]
                       (c/on-nodes test [node] db/start!)
                       (reset! victim nil)
                       {:restarted node})))))
      (teardown! [this test]
        (util/meh (net/heal! (:net test) test))
        this))))

(defn full-nemesis
  "Composes all nemeses; the generator decides which faults actually fire."
  []
  (nemesis/compose
    {{:start-partition :start
      :stop-partition  :stop}        (nemesis/partition-random-halves)
     #{:start-s3-outage :stop-s3-outage
       :start-s3-latency :stop-s3-latency} (s3-nemesis)
     #{:start-split-commit :stop-split-commit} (split-commit-nemesis)
     #{:trim-local}                  (trim-nemesis)
     #{:move-leaders}                (leader-move-nemesis)
     #{:churn-member}                (member-churn-nemesis)}))

;; ---------------------------------------------------------------------------
;; Generator
;; ---------------------------------------------------------------------------

(def ^:private fault->events
  {"partition"  [:start-partition :stop-partition]
   "s3-outage"  [:start-s3-outage :stop-s3-outage]
   "s3-latency" [:start-s3-latency :stop-s3-latency]
   "split-commit" [:start-split-commit :stop-split-commit]})

;; Background single-shot control ops (not start/stop faults): a leader move and
;; a member churn. Each, when selected, runs steadily throughout the test —
;; spread across the inter-fault gaps and, on its own, when no start/stop fault
;; is enabled. (The final-read trim is not here: it is a one-shot coverage step
;; driven by --final-read-tier, not a recurring op — see trim-nemesis.)
(def ^:private fault->bg-op
  {"leader-move"  {:type :info :f :move-leaders}
   "member-churn" {:type :info :f :churn-member}})

(def known-faults
  "Every token --faults accepts (start/stop faults plus background ops)."
  (into (set (keys fault->events)) (keys fault->bg-op)))

(defn validate-faults!
  "Throws if any --faults token is unknown, so a typo fails fast at startup
  rather than silently disabling a fault and passing green."
  [opts]
  (let [unknown (remove known-faults (faults opts))]
    (when (seq unknown)
      (throw (ex-info (str "Unknown --faults token(s): " (str/join ", " (sort unknown))
                           "; known: " (str/join ", " (sort known-faults)))
                      {:unknown (vec unknown) :known known-faults})))))

(defn nemesis-generator
  "Rotates through the enabled start/stop faults one at a time, each led by a
  quiet baseline period (so the workload establishes itself before the first
  fault, and recovers between faults). Background single-shot control ops
  selected via --faults (`leader-move`, `member-churn`) run steadily throughout —
  between fault transitions and, on their own, when no start/stop fault is
  enabled — so the writer-fencing and member-departure paths stay exercised. With
  nothing selected, an empty generator — never a long sleep, which would deadlock
  a phase barrier on the nemesis."
  [opts]
  (let [fs           (faults opts)
        interval     (or (:nemesis-interval opts) 15)
        bg-ops       (keep fault->bg-op (sort fs))
        fault-events (keep fault->events (sort fs))
        ;; One inter-fault gap: fire each background op twice across the
        ;; interval, or, with no background op, just a quiet sleep.
        spacer       (if (seq bg-ops)
                       (let [gap (gen/sleep (/ interval (count bg-ops) 2))]
                         (vec (mapcat (fn [op] [gap op gap op]) bg-ops)))
                       [(gen/sleep interval)])]
    (cond
      (seq fault-events)
      (mapcat (fn [[start stop]]
                (concat spacer [{:type :info :f start}]
                        spacer [{:type :info :f stop}]))
              (cycle fault-events))

      (seq bg-ops)
      (gen/stagger (/ interval 2) (cycle bg-ops))

      :else [])))

;; ---------------------------------------------------------------------------
;; Still stubbed
;; ---------------------------------------------------------------------------
;;
;; force-trim   — drop a stream's local retention so f_local crosses the seam
;;                n: drives reads to S3 (Tier overlap / Exactly-once) and, when
;;                pushed past un-uploaded data, Reset safety + bounded loss.
;;                Needs the bounded-durability checker first.
