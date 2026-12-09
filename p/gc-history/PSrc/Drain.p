/* Turning the history off: the grace period set back to zero.

   Roots are modelled by their revision only. The stream's current root (the
   head) records the oldest kept root, or -1 when it has no history, and the
   replica reader holds the live history the next commit records: the oldest
   kept root, or -1 once the history is dropped.

   A commit with a grace period keeps the root before it. With no grace period,
   a manifest that still has a history records the new root as the oldest kept
   root and deletes the root before it. That delete is handed off and can fail.
   Commits of a manifest with no history are left out of that failure: they
   delete the root before them as the plugin did before the history existed.

   A reaper run is split in two, so commits and changes to the grace period can
   land between its start and its result:

     1. eDrainRunStart - read the head, the oldest kept root it records, the
        live history and the grace period, and delete every root below the
        recorded oldest root
     2. eDrainRunFinish - apply the result: with a grace period, the new oldest
        kept root; with none, drop the history when the rule allows it */

/* When a run's result drops the history. The run is drained when it started
   with no grace period and the head recorded itself as the oldest kept root,
   so nothing below the head was left after its delete.
     - NO_COMMIT:        drained, no grace period now, and no commit since the
                         run started
     - SAME_LIVE:        drained, no grace period now, and the live history is
                         the one the run started from
     - PERSISTED_OLDEST: SAME_LIVE, or the live history's oldest kept root is
                         the head, because a commit with no grace period
                         recorded itself */
enum DropRule { NO_COMMIT, SAME_LIVE, PERSISTED_OLDEST }

event eDrainCommit: bool;
event eDrainSetGrace: bool;
event eDrainRunStart;
event eDrainRunFinish;
event eDrainExpireAll: bool;
event eDrainStepDone;
event eDrainQuery: machine;
event eDrainState: (head: int, recorded: int, live: int, bucket: set[int]);

/* Spec event: the stream's state after every change. committed is every
   revision ever committed. */
event eDrainChanged: (head: int, recorded: int, live: int, bucket: set[int],
                      committed: set[int]);

machine Stream {
  var rule: DropRule;
  var driver: machine;
  var grace: bool;
  var head: int;
  var recorded: int;
  var live: int;
  var bucket: set[int];
  var committed: set[int];

  /* The running run's snapshot and result. */
  var running: bool;
  var runHead: int;
  var runRecorded: int;
  var runLive: int;
  var runGrace: bool;
  var runOldest: int;

  start state Serving {
    entry (init: (rule: DropRule, driver: machine, grace: bool)) {
      rule = init.rule;
      driver = init.driver;
      grace = init.grace;
      /* Root 1 is committed with a history and roots 1 and 2 are kept. */
      head = 2;
      recorded = 1;
      live = 1;
      bucket += (1);
      bucket += (2);
      committed += (1);
      committed += (2);
      changed();
    }

    on eDrainCommit do (deleteFails: bool) {
      var prev: int;
      prev = head;
      head = head + 1;
      bucket += (head);
      committed += (head);
      if (grace) {
        if (live == -1) {
          live = head;
        }
      } else if (live != -1) {
        live = head;
        if (!deleteFails) {
          bucket -= (prev);
        }
      } else {
        bucket -= (prev);
      }
      recorded = live;
      changed();
      send driver, eDrainStepDone;
    }

    on eDrainSetGrace do (g: bool) {
      grace = g;
      send driver, eDrainStepDone;
    }

    on eDrainRunStart do {
      var r: int;
      var below: set[int];
      if (!running && recorded != -1 && live != -1) {
        running = true;
        runHead = head;
        runRecorded = recorded;
        runLive = live;
        runGrace = grace;
        runOldest = live;
        foreach (r in bucket) {
          if (r < recorded) {
            below += (r);
          }
        }
        foreach (r in below) {
          bucket -= (r);
        }
        changed();
      }
      send driver, eDrainStepDone;
    }

    /* With a grace period, the walk finds that every kept root up to the
       head expired, or that none did. */
    on eDrainExpireAll do (all: bool) {
      if (running && runGrace && all) {
        runOldest = runHead;
      }
      send driver, eDrainStepDone;
    }

    on eDrainRunFinish do {
      var drained: bool;
      var drop: bool;
      if (running) {
        running = false;
        drained = !runGrace && runRecorded == runHead;
        if (drained && !grace) {
          if (rule == NO_COMMIT) {
            drop = head == runHead;
          } else if (rule == SAME_LIVE) {
            drop = live == runLive;
          } else {
            drop = live == runLive || live == head;
          }
        }
        if (drop) {
          live = -1;
        } else if (live == runLive && runOldest != runLive) {
          live = runOldest;
        }
        changed();
      }
      send driver, eDrainStepDone;
    }

    on eDrainQuery do (from: machine) {
      send from, eDrainState, (head = head, recorded = recorded, live = live, bucket = bucket);
    }
  }

  fun changed() {
    announce eDrainChanged, (head = head, recorded = recorded, live = live, bucket = bucket,
                             committed = committed);
  }
}
