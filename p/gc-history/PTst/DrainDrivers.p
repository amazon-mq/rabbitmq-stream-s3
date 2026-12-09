/* Test drivers for turning the history off.

   Each driver makes a bounded number of steps, chosen by the checker: a
   commit, whose handed-off delete may fail; the start of a reaper run, the
   walk's result, and the run's result; and, when flips are allowed, a change
   of the grace period. The grace period is zero to start with.

   For the anti-vacuity check, the driver then sets the grace period to zero
   and lets the stream settle: a commit, a run with nothing landing in it, and
   one more commit. The history must be dropped and the head must be the only
   root. */

fun DrainStep(stream: machine, ev: event, payload: any) {
  send stream, ev, payload;
  receive { case eDrainStepDone: { } }
}

fun DrainExplore(self: machine, rule: DropRule, flips: bool, steps: int) {
  var stream: machine;
  var i: int;
  var c: int;
  var s: (head: int, recorded: int, live: int, bucket: set[int]);

  stream = new Stream((rule = rule, driver = self, grace = false));
  while (i < steps) {
    c = choose(5);
    if (c == 0) {
      DrainStep(stream, eDrainCommit, $);
    } else if (c == 1) {
      DrainStep(stream, eDrainRunStart, null);
    } else if (c == 2) {
      DrainStep(stream, eDrainExpireAll, $);
    } else if (c == 3) {
      DrainStep(stream, eDrainRunFinish, null);
    } else if (flips) {
      DrainStep(stream, eDrainSetGrace, $);
    }
    i = i + 1;
  }

  DrainStep(stream, eDrainRunFinish, null);
  DrainStep(stream, eDrainSetGrace, false);
  DrainStep(stream, eDrainCommit, false);
  DrainStep(stream, eDrainRunStart, null);
  DrainStep(stream, eDrainRunFinish, null);
  DrainStep(stream, eDrainCommit, false);
  send stream, eDrainQuery, self;
  receive { case eDrainState: (st: (head: int, recorded: int, live: int, bucket: set[int])) { s = st; } }
  assert s.live == -1 && s.recorded == -1, "drain: the history was not dropped";
  assert sizeof(s.bucket) == 1 && s.head in s.bucket, "drain: roots are left besides the head";
}

machine DriverDrainNoCommit { start state Init { entry { DrainExplore(this, NO_COMMIT, true, 8); } } }
machine DriverDrainSameLive { start state Init { entry { DrainExplore(this, SAME_LIVE, true, 8); } } }
machine DriverDrainSameLiveFixedGrace { start state Init { entry { DrainExplore(this, SAME_LIVE, false, 8); } } }
machine DriverDrainPersistedOldest { start state Init { entry { DrainExplore(this, PERSISTED_OLDEST, false, 8); } } }

/* HOLD + anti-vacuity: with the history dropped only when no commit landed
   during the run, no root is left and no kept root is deleted, whatever the
   grace period does in between. */
test tcDrainNoCommit [main = DriverDrainNoCommit]:
  assert DrainClean in { DriverDrainNoCommit, Stream };

/* HOLD: comparing the live history is enough while the grace period stays at
   zero. */
test tcDrainSameLiveFixedGrace [main = DriverDrainSameLiveFixedGrace]:
  assert DrainClean in { DriverDrainSameLiveFixedGrace, Stream };

/* GATE (MUST fail): the grace period is set above zero and back during a run.
   A commit in between keeps the head and leaves the live history unchanged, so
   the run's result drops the history and the old head is left. */
test tcDrainSameLive [main = DriverDrainSameLive]:
  assert DrainClean in { DriverDrainSameLive, Stream };

/* GATE (MUST fail): a commit during the run recorded itself as the oldest kept
   root, but its delete of the run's head failed. Dropping the history leaves
   that root. */
test tcDrainPersistedOldest [main = DriverDrainPersistedOldest]:
  assert DrainClean in { DriverDrainPersistedOldest, Stream };
