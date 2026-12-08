/* The replica reader for one epoch (`rabbitmq_stream_s3_replica_reader`).

   On start it reads the leader's local log and the committed manifest, and
   reconciles them with the configured decision. Then it uploads committed
   chunks and applies remote retention, each as a fenced write. Any failed
   write, or a gap between the manifest and the local log, sends it back to
   reconciliation, as a restart of the real process would. A reader whose
   epoch is no longer current stops.

   `fenceOnReconcile` writes the manifest with the reader's epoch even when
   reconciliation changes nothing, so a deposed reader can no longer write. */
machine ReplicaReader {
  var cfg: Config;
  var epoch: int;
  var cluster: machine;
  var store: machine;
  var rev: int;
  var m: Manifest;
  var stepsLeft: int;
  var retries: int;

  start state Init {
    entry (init: (cfg: Config, epoch: int, cluster: machine, store: machine)) {
      cfg = init.cfg;
      epoch = init.epoch;
      cluster = init.cluster;
      store = init.store;
      stepsLeft = cfg.readerSteps;
      retries = 0;
      goto Reconcile;
    }
  }

  state Reconcile {
    entry {
      var hist: seq[Chunk];
      var lf: int;
      var ok: bool;
      var storeEpoch: int;
      var v: Verdict;
      var m2: Manifest;
      var removed: seq[Chunk];
      var isReset: bool;

      if (stepsLeft <= 0) { goto Done; }
      stepsLeft = stepsLeft - 1;

      send cluster, eGetLeaderLog, (from = this, epoch = epoch);
      receive {
        case eLeaderLog: (p: (ok: bool, hist: seq[Chunk], lf: int)) {
          ok = p.ok;
          hist = p.hist;
          lf = p.lf;
        }
      }
      if (!ok) { goto Done; }

      send store, eStoreRead, this;
      receive {
        case eStoreState: (s: (rev: int, epoch: int, m: Manifest)) {
          rev = s.rev;
          storeEpoch = s.epoch;
          m = s.m;
        }
      }
      if (storeEpoch > epoch) { goto Done; }

      v = Decide(cfg.decision, hist, lf, m);
      announce eOutcome, v.outcome;

      if (v.outcome == RETRY) {
        retries = retries + 1;
        if (retries > 3) { goto Done; }
        goto Reconcile;
      }

      m2 = m;
      isReset = false;
      if (v.outcome == TRUNCATE) {
        m2 = (f = m.f, n = v.cut + 1, chunks = Slice(m.chunks, 0, v.cut + 1 - m.f));
        removed = Slice(m.chunks, v.cut + 1 - m.f, sizeof(m.chunks));
      } else if (v.outcome == RESET) {
        m2 = (f = v.cut, n = v.cut, chunks = default(seq[Chunk]));
        removed = m.chunks;
        isReset = true;
      }

      if (v.outcome != MATCH || cfg.fenceOnReconcile) {
        if (!Cas(m2, RECONCILE, removed, isReset, lf)) { goto Reconcile; }
      }
      send cluster, eReconciled, epoch;
      goto Working;
    }
  }

  state Working {
    entry {
      var ok: bool;
      var gap: bool;
      var chunks: seq[Chunk];
      var m2: Manifest;
      var empty: seq[Chunk];
      var c: Chunk;

      while (stepsLeft > 0) {
        stepsLeft = stepsLeft - 1;
        if ($) {
          send cluster, eGetCommitted, (from = this, epoch = epoch, from_n = m.n);
          receive {
            case eCommittedChunks: (p: (ok: bool, gap: bool, chunks: seq[Chunk])) {
              ok = p.ok;
              gap = p.gap;
              chunks = p.chunks;
            }
          }
          if (!ok) { goto Done; }
          if (gap) { goto Reconcile; }
          if (sizeof(chunks) > 0) {
            m2 = m;
            foreach (c in chunks) {
              m2.chunks += (sizeof(m2.chunks), c);
            }
            m2.n = m.n + sizeof(chunks);
            if (!Cas(m2, APPEND, empty, false, 0)) { goto Reconcile; }
          }
        } else {
          if (m.f < m.n) {
            m2 = (f = m.f + 1, n = m.n, chunks = Slice(m.chunks, 1, sizeof(m.chunks)));
            if (!Cas(m2, RETENTION, empty, false, 0)) { goto Reconcile; }
          }
        }
      }
      goto Done;
    }
  }

  state Done {
    ignore eLeaderLog, eStoreState, eCommittedChunks, eCasResult;
  }

  fun Cas(m2: Manifest, reason: Reason, removed: seq[Chunk], isReset: bool, lf: int): bool {
    var ok: bool;
    send store, eStoreCas, (from = this, rev = rev, epoch = epoch, m = m2,
                            reason = reason, removed = removed, isReset = isReset, lf = lf);
    receive {
      case eCasResult: (b: bool) { ok = b; }
    }
    if (ok) {
      rev = rev + 1;
      m = m2;
    }
    return ok;
  }
}
