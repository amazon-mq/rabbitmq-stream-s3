/* Test drivers. Each builds the fixed scenario with one configuration and
   starts the writer, the members and the reader together, so the truncation,
   the syncs, local retention, R2's connection and the read interleave. */

fun Design(): Config {
  return (deleteAfterCommit = true, rewriteSpanning = true,
          leaderEpochCheck = true, replicaEpochCheck = true,
          readerCheckOn404 = true, readerEpochOn404 = true,
          readerEpochOnExhausted = true, readerCheckOnHandoff = true, steps = 12);
}

fun OldManifest(): Manifest {
  var m: Manifest;
  m.f = 0;
  m.n = 6;
  m.entries += (0, (offset = 0, uid = UidG1(), isGroup = true));
  m.entries += (1, (offset = 4, uid = UidF2(), isGroup = false));
  m.epochs += (0, (id = 5, epoch = 1));
  return m;
}

fun OldObjects(): map[int, Obj] {
  var objs: map[int, Obj];
  var children: seq[Entry];
  var none: seq[Entry];
  var noChunks: seq[Chunk];
  objs[UidF0()] = (isGroup = false, chunks = Range(0, 2, 1), children = none);
  objs[UidF1()] = (isGroup = false, chunks = Range(2, 4, 1), children = none);
  objs[UidF2()] = (isGroup = false, chunks = Range(4, 6, 1), children = none);
  children += (0, (offset = 0, uid = UidF0(), isGroup = false));
  children += (1, (offset = 2, uid = UidF1(), isGroup = false));
  objs[UidG1()] = (isGroup = true, chunks = noChunks, children = children);
  return objs;
}

fun Start(cfg: Config) {
  var store: machine;
  var caches: seq[machine];
  var members: machine;
  var i: int;
  store = new Store((root = OldManifest(), objects = OldObjects()));
  i = 0;
  while (i < 3) {
    caches += (i, new Cache((epoch = 1, rev = 0, m = OldManifest())));
    i = i + 1;
  }
  members = new Members((cfg = cfg, caches = caches));
  new Reader((cfg = cfg, store = store, cache = caches[2], members = members));
  new Writer((cfg = cfg, store = store, caches = caches));
}

machine DriverDesign {
  start state Init { entry { Start(Design()); } }
}

machine DriverDeleteFirst {
  start state Init { entry { var c: Config; c = Design(); c.deleteAfterCommit = false; Start(c); } }
}

machine DriverNoRewrite {
  start state Init { entry { var c: Config; c = Design(); c.rewriteSpanning = false; Start(c); } }
}

/* The leader keeps its check, so only a replica can trim unsafely. */
machine DriverNoReplicaRetentionCheck {
  start state Init { entry { var c: Config; c = Design(); c.replicaEpochCheck = false; Start(c); } }
}

machine DriverSkipOn404 {
  start state Init { entry { var c: Config; c = Design(); c.readerCheckOn404 = false; Start(c); } }
}

/* Continue after a 404 without comparing epochs. The handoff check is still
   on, so this shows the 404 comparison is needed on its own. */
machine DriverNoEpochOn404 {
  start state Init { entry { var c: Config; c = Design(); c.readerEpochOn404 = false; Start(c); } }
}

/* Continue on a manifest refreshed at the end of the old one without
   comparing epochs. */
machine DriverNoEpochOnExhausted {
  start state Init { entry { var c: Config; c = Design(); c.readerEpochOnExhausted = false; Start(c); } }
}

machine DriverNoHandoffCheck {
  start state Init { entry { var c: Config; c = Design(); c.readerCheckOnHandoff = false; Start(c); } }
}

module System = { Store, Cache, Writer, Members, Reader };

/* Must hold. */
test tcDesign [main = DriverDesign]:
  assert NoDanglingReference, Agreement, ReaderConsistency, QuorumOrTiered in
  (union System, { DriverDesign });

/* Validation gates: each must fail with the named monitor. */
test tcDeleteFirst [main = DriverDeleteFirst]:
  assert NoDanglingReference in (union System, { DriverDeleteFirst });

test tcNoRewrite [main = DriverNoRewrite]:
  assert Agreement in (union System, { DriverNoRewrite });

test tcNoReplicaRetentionCheck [main = DriverNoReplicaRetentionCheck]:
  assert QuorumOrTiered in (union System, { DriverNoReplicaRetentionCheck });

test tcSkipOn404 [main = DriverSkipOn404]:
  assert ReaderConsistency in (union System, { DriverSkipOn404 });

test tcNoEpochOn404 [main = DriverNoEpochOn404]:
  assert ReaderConsistency in (union System, { DriverNoEpochOn404 });

test tcNoEpochOnExhausted [main = DriverNoEpochOnExhausted]:
  assert ReaderConsistency in (union System, { DriverNoEpochOnExhausted });

test tcNoHandoffCheck [main = DriverNoHandoffCheck]:
  assert ReaderConsistency in (union System, { DriverNoHandoffCheck });

/* Reachability witnesses under the design: each must fail, showing that
   tcDesign reaches a 404, a reader failure, a reader that recovers from a 404
   and reads the new timeline to its end, and replica trims of new chunks. */
test tcReach404 [main = DriverDesign]:
  assert Witness404 in (union System, { DriverDesign });

test tcReachReaderFailed [main = DriverDesign]:
  assert WitnessReaderFailed in (union System, { DriverDesign });

test tcReachRecovered404 [main = DriverDesign]:
  assert WitnessRecovered404 in (union System, { DriverDesign });

test tcReachExtended [main = DriverDesign]:
  assert WitnessExtended in (union System, { DriverDesign });

test tcReachReplicaTrim [main = DriverDesign]:
  assert WitnessReplicaTrim in (union System, { DriverDesign });
