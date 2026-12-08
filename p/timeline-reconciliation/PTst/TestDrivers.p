/* Test drivers. Each driver starts a store and a cluster with one
   configuration; the cluster and the replica readers then pick their own
   actions nondeterministically. */

fun Cfg(decision: Decision, crashes: bool, wipes: bool, userRetention: bool,
        uploadUncommitted: bool, retentionGate: bool, fenceOnReconcile: bool): Config {
  return (decision = decision, crashes = crashes, wipes = wipes,
          userRetention = userRetention, uploadUncommitted = uploadUncommitted,
          retentionGate = retentionGate, fenceOnReconcile = fenceOnReconcile,
          steps = 30, readerSteps = 10, script = default(seq[Step]));
}

fun Script(actions: seq[int]): seq[Step] {
  var out: seq[Step];
  var i: int;
  i = 0;
  while (i < sizeof(actions)) {
    if (actions[i] >= 100) {
      /* 100 * (action + 1) + member: an action on a given member. */
      out += (sizeof(out), (a = actions[i] / 100 - 1, i = actions[i] % 100));
    } else {
      out += (sizeof(out), (a = actions[i], i = -1));
    }
    i = i + 1;
  }
  return out;
}

/* Upload two chunks in epoch 1, wipe every member, elect, write two chunks in
   the new timeline, and run local retention before the new reader starts. */
fun WipeThenTrimScript(): seq[Step] {
  var a: seq[int];
  a += (0, 0); a += (1, 0); a += (2, 1); a += (3, 1); a += (4, 1); a += (5, 1);
  a += (6, 10); a += (7, 10); a += (8, 10);
  a += (9, 600); a += (10, 601); a += (11, 602);
  a += (12, 6); a += (13, 0); a += (14, 0); a += (15, 7); a += (16, 9);
  return Script(a);
}

/* Commit two chunks in epoch 1, lose them on every member, elect, start the
   new reader, write three chunks in the new timeline and run local retention.
   The epoch 1 reader can fetch the two chunks before the crashes and commit
   them after the new reader has reconciled. */
fun CrashThenStaleCommitScript(): seq[Step] {
  var a: seq[int];
  a += (0, 0); a += (1, 0); a += (2, 1); a += (3, 1);
  a += (4, 10); a += (5, 10);
  a += (6, 500); a += (7, 501); a += (8, 502);
  a += (9, 6); a += (10, 9); a += (11, 10); a += (12, 10);
  a += (13, 0); a += (14, 0); a += (15, 0); a += (16, 7);
  return Script(a);
}

/* Commit three chunks with only the first two synced on the leader and one
   replica, crash both, elect, and write in the new epoch. */
fun CrashTailScript(): seq[Step] {
  var a: seq[int];
  a += (0, 0); a += (1, 0); a += (2, 1); a += (3, 1);
  a += (4, 400); a += (5, 401); a += (6, 402);
  a += (7, 0); a += (8, 1); a += (9, 1);
  a += (10, 10); a += (11, 10); a += (12, 10);
  a += (13, 500); a += (14, 501);
  a += (15, 6); a += (16, 0); a += (17, 9);
  return Script(a);
}

/* Commit two chunks, give one replica only the first, wipe the other two
   members, elect, and write in the new epoch. */
fun WipeTailScript(): seq[Step] {
  var a: seq[int];
  a += (0, 0); a += (1, 0); a += (2, 1); a += (3, 1); a += (4, 1);
  a += (5, 10); a += (6, 10); a += (7, 10);
  a += (8, 600); a += (9, 601);
  a += (10, 6); a += (11, 0); a += (12, 9);
  return Script(a);
}

/* Sync the first chunk everywhere, commit two more, let the epoch 1 reader
   upload and apply remote retention, lose the two chunks on every member,
   elect, and write in the new epoch. When remote retention has moved the
   manifest's first offset past the first chunk, the last common chunk is
   below the manifest. */
fun BelowFloorScript(): seq[Step] {
  var a: seq[int];
  a += (0, 0); a += (1, 1); a += (2, 1);
  a += (3, 400); a += (4, 401); a += (5, 402);
  a += (6, 0); a += (7, 0); a += (8, 1); a += (9, 1); a += (10, 1); a += (11, 1);
  a += (12, 10); a += (13, 10); a += (14, 10); a += (15, 10); a += (16, 10); a += (17, 10);
  a += (18, 500); a += (19, 501); a += (20, 502);
  a += (21, 6); a += (22, 0); a += (23, 9);
  return Script(a);
}

fun WithScript(c: Config, script: seq[Step]): Config {
  c.script = script;
  return c;
}

fun Start(cfg: Config) {
  var store: machine;
  store = new Store();
  new Cluster((cfg = cfg, store = store));
}

/* The design with every fault enabled. */
machine DriverDesign {
  start state Init {
    entry { Start(Cfg(OSIRIS, true, true, true, false, true, true)); }
  }
}

/* No faults: every reconciliation must be a MATCH. */
/* Commit two chunks in epoch 1 and let its reader upload them, elect, write in
   the new epoch, and let user retention trim the new leader's log to the
   manifest's next offset before the new reader starts. No faults. */
fun BoundaryScript(): seq[Step] {
  var a: seq[int];
  a += (0, 0); a += (1, 1); a += (2, 0); a += (3, 1);
  a += (4, 10); a += (5, 10); a += (6, 10); a += (7, 10); a += (8, 10); a += (9, 10);
  a += (10, 6); a += (11, 0); a += (12, 1);
  a += (13, 8); a += (14, 8); a += (15, 9);
  return Script(a);
}

machine DriverBoundary {
  start state Init {
    entry { Start(WithScript(Cfg(OSIRIS, false, false, true, false, true, true), BoundaryScript())); }
  }
}

machine DriverNoFaults {
  start state Init {
    entry { Start(Cfg(OSIRIS, false, false, false, false, true, true)); }
  }
}

/* No faults, but uncommitted chunks are uploaded (the bug fixed by uploading
   only committed chunks). */
machine DriverUploadUncommitted {
  start state Init {
    entry { Start(Cfg(OSIRIS, false, false, false, true, true, true)); }
  }
}

/* The current code: open with `empty` and reset when out of range. */
machine DriverPrevEmpty {
  start state Init {
    entry { Start(Cfg(PREV_EMPTY, true, true, false, false, true, true)); }
  }
}

/* The current code with a lost committed tail. */
machine DriverPrevEmptyCrashTail {
  start state Init {
    entry { Start(WithScript(Cfg(PREV_EMPTY, true, false, false, false, true, true), CrashTailScript())); }
  }
}

/* The local retention gate with the scripted wipe: must hold. */
machine DriverRetentionGate {
  start state Init {
    entry { Start(WithScript(Cfg(OSIRIS, false, true, false, false, true, true), WipeThenTrimScript())); }
  }
}

/* The same script without the gate. */
machine DriverNoRetentionGate {
  start state Init {
    entry { Start(WithScript(Cfg(OSIRIS, false, true, false, false, false, true), WipeThenTrimScript())); }
  }
}

/* The fencing write on a MATCH with the scripted stale commit: must hold. */
machine DriverFence {
  start state Init {
    entry { Start(WithScript(Cfg(OSIRIS, true, false, false, false, true, true), CrashThenStaleCommitScript())); }
  }
}

/* The same script without the fencing write. */
machine DriverNoFence {
  start state Init {
    entry { Start(WithScript(Cfg(OSIRIS, true, false, false, false, true, false), CrashThenStaleCommitScript())); }
  }
}

/* Scripted setups that reach a truncation or a reset that removes chunks.
   Each is run once with the safety monitors, which must hold, and once with
   `Witness`, which must fail, so the hold cannot pass vacuously. */
machine DriverBelowFloor {
  start state Init {
    entry {
      announce eWitnessTarget, RESET;
      Start(WithScript(Cfg(OSIRIS, true, false, false, false, true, true), BelowFloorScript()));
    }
  }
}
machine DriverCrashTail {
  start state Init {
    entry {
      announce eWitnessTarget, TRUNCATE;
      Start(WithScript(Cfg(OSIRIS, true, false, false, false, true, true), CrashTailScript()));
    }
  }
}

machine DriverReachResetCrash {
  start state Init {
    entry {
      announce eWitnessTarget, RESET;
      Start(Cfg(OSIRIS, true, false, false, false, true, true));
    }
  }
}

machine DriverReachResetWipe {
  start state Init {
    entry {
      announce eWitnessTarget, RESET;
      Start(Cfg(OSIRIS, false, true, false, false, true, true));
    }
  }
}

machine DriverWipeTail {
  start state Init {
    entry {
      announce eWitnessTarget, TRUNCATE;
      Start(WithScript(Cfg(OSIRIS, false, true, false, false, true, true), WipeTailScript()));
    }
  }
}

module System = { Store, Cluster, ReplicaReader };

/* Must hold. */
test tcDesign [main = DriverDesign]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverDesign });

/* Must hold. */
test tcNoFaultsOnlyMatch [main = DriverNoFaults]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety, OnlyMatch in
  (union System, { DriverNoFaults });

/* Must hold. The scripted setups exercise truncation and the reset of a
   manifest whose last common chunk is below its first offset, which the
   unscripted `tcDesign` rarely reaches. */
test tcDesignCrashTail [main = DriverCrashTail]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverCrashTail });

test tcDesignWipeTail [main = DriverWipeTail]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverWipeTail });

test tcDesignBelowFloor [main = DriverBelowFloor]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverBelowFloor });

/* Must fail with OnlyMatch. */
test tcUploadUncommitted [main = DriverUploadUncommitted]:
  assert OnlyMatch in
  (union System, { DriverUploadUncommitted });

/* Must fail with Agreement or NoExtraLoss. */
test tcPrevEmpty [main = DriverPrevEmpty]:
  assert Agreement, NoExtraLoss in
  (union System, { DriverPrevEmpty });

/* Must hold. */
test tcRetentionGate [main = DriverRetentionGate]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverRetentionGate });

/* Must fail with NoExtraLoss: the reset before reconciliation discards valid
   history. */
test tcPrevEmptyOverDelete [main = DriverPrevEmptyCrashTail]:
  assert NoExtraLoss in
  (union System, { DriverPrevEmptyCrashTail });

/* Must fail with LeaderTrimSafety. */
test tcNoRetentionGate [main = DriverNoRetentionGate]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverNoRetentionGate });

/* Must hold. */
test tcFence [main = DriverFence]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverFence });

/* Must fail with LeaderTrimSafety. */
test tcNoFence [main = DriverNoFence]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverNoFence });

/* Must hold: keeping a manifest that ends where the leader's log starts in a
   later epoch, without faults. */
test tcBoundaryMatch [main = DriverBoundary]:
  assert Agreement, NoExtraLoss, LeaderTrimSafety in
  (union System, { DriverBoundary });

/* Reachability witnesses: each must fail with "Witness: ...". */
test tcReachResetBelowFloor [main = DriverBelowFloor]:
  assert Witness in (union System, { DriverBelowFloor });

test tcReachTruncateCrash [main = DriverCrashTail]:
  assert Witness in (union System, { DriverCrashTail });

test tcReachResetCrash [main = DriverReachResetCrash]:
  assert Witness in (union System, { DriverReachResetCrash });

test tcReachResetWipe [main = DriverReachResetWipe]:
  assert Witness in (union System, { DriverReachResetWipe });

test tcReachTruncateWipe [main = DriverWipeTail]:
  assert Witness in (union System, { DriverWipeTail });

test tcReachBoundaryMatch [main = DriverBoundary]:
  assert BoundaryWitness in (union System, { DriverBoundary });
