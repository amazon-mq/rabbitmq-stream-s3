/* Test drivers for the GC model with a manifest history.

   Three histories:

     - Rebalance: a rebalance factors the oldest root's groups into a new
       kilo-group, and retention then drops the whole kilo-group. A kept root in
       between references the kilo-group, which starts below the oldest root's
       first_offset and is neither root's leading group
     - Reset: a reset commits an empty root at a lower offset, and new groups
       follow it, while roots from before the reset are still kept
     - Uncommitted: a deposed writer's root, built on the same parent as the
       committed one but with more retention applied, is the oldest root in the
       bucket once the parent expires

   The holds use the WRITER_BOUND rule with a fresh read of the current root
   before each delete. Each gate changes one of those and must fail.

   The bound rises only at a commit, so the anti-vacuity checks commit once more
   after the roots that hold a group expire. */

fun grp(offset: int, uid: int): Grp { return (offset = offset, uid = uid); }

fun mkRoot(id: int, first: int, floor: int, lead: Grp, leadKind: LeadKind,
           groups: set[Grp], reset: bool): Root {
  var none: seq[int];
  return (id = id, first = first, floor = floor, lead = lead, leadKind = leadKind,
          groups = groups, reset = reset, resets = none, historyFirst = first);
}

fun GcSnapshot(gc: machine) {
  send gc, eGcSnapshot;
  receive { case eGcSnapshotDone: { } }
}
fun GcClassify(gc: machine) {
  send gc, eGcClassify;
  receive { case eGcClassifyDone: { } }
}
fun GcExecute(gc: machine) {
  send gc, eGcExecute;
  receive { case eGcExecuteDone: { } }
}
fun Sweep(gc: machine) {
  GcSnapshot(gc);
  GcClassify(gc);
  GcExecute(gc);
}
fun Expire(reaper: machine, n: int) {
  send reaper, eReaperExpire, n;
  receive { case eReaperDone: { } }
}
fun Run(w: machine) {
  send w, eWriterRun;
  receive { case eWriterDone: { } }
}
fun Has(self: machine, store: machine, g: Grp): bool {
  var present: bool;
  send store, eHasGroup, (from = self, g = g);
  receive { case eHasResult: (b: bool) { present = b; } }
  return present;
}

/* A writer with one step: commit root id with the given first entry and groups,
   and no new objects. */
fun touchWriter(self: machine, store: machine, id: int, first: int, lead: Grp,
                groups: set[Grp]): machine {
  var steps: seq[Step];
  steps += (0, (puts = default(seq[Grp]),
                root = mkRoot(id, first, first + 100, lead, LEAD_GROUP, groups, false)));
  return new Writer((store = store, driver = self, steps = steps));
}

/* Rebalance history.
     root 1: first entry g(800, 1), floor 1000; groups 800, 2000, 3000
     root 2: a rebalance factors them into the kilo-group k(800, 9) and adds
             g(4000, 4); first entry k(800, 9), floor 1000
     root 3: retention drops k(800, 9); first entry g(4000, 4), floor 4100
   An orphan group o(100, 7) from an earlier era is below everything. */
fun rebalanceInitial(): set[Grp] {
  var s: set[Grp];
  s += (grp(100, 7));
  s += (grp(800, 1));
  s += (grp(2000, 2));
  s += (grp(3000, 3));
  return s;
}
fun rebalanceRoot1(): Root {
  var gs: set[Grp];
  gs += (grp(800, 1)); gs += (grp(2000, 2)); gs += (grp(3000, 3));
  return mkRoot(1, 800, 1000, grp(800, 1), LEAD_GROUP, gs, false);
}
fun rebalanceSteps(): seq[Step] {
  var steps: seq[Step];
  var puts: seq[Grp];
  var gs: set[Grp];
  puts += (0, grp(800, 9));
  puts += (1, grp(4000, 4));
  gs += (grp(800, 9)); gs += (grp(800, 1)); gs += (grp(2000, 2));
  gs += (grp(3000, 3)); gs += (grp(4000, 4));
  steps += (0, (puts = puts, root = mkRoot(2, 800, 1000, grp(800, 9), LEAD_KGROUP, gs, false)));
  puts = default(seq[Grp]);
  gs = default(set[Grp]);
  gs += (grp(4000, 4));
  steps += (1, (puts = puts, root = mkRoot(3, 4000, 4100, grp(4000, 4), LEAD_GROUP, gs, false)));
  return steps;
}

/* Run the rebalance history to the end, then sweep. The orphan is reclaimed at
   once, and the groups root 3 dropped are reclaimed once roots 1 and 2 have
   expired and a commit has raised the bound. */
fun ScenarioRebalance(self: machine, rule: Rule) {
  var store: machine; var writer: machine; var reaper: machine; var gc: machine;
  var roots: seq[Root];
  var gs: set[Grp];

  roots += (0, rebalanceRoot1());
  store = new Store((objects = rebalanceInitial(), roots = roots));
  writer = new Writer((store = store, driver = self, steps = rebalanceSteps()));
  reaper = new Reaper((store = store, driver = self));
  gc = new GC((rule = rule, fresh = true, store = store, driver = self));

  Run(writer);
  Sweep(gc);
  assert !Has(self, store, grp(100, 7)), "rebalance: the orphan (100, 7) was not reclaimed";
  Expire(reaper, 2);
  gs += (grp(4000, 4));
  Run(touchWriter(self, store, 4, 4000, grp(4000, 4), gs));
  Sweep(gc);
  assert !Has(self, store, grp(800, 9)), "rebalance: (800, 9) was not reclaimed";
  assert !Has(self, store, grp(800, 1)), "rebalance: (800, 1) was not reclaimed";
  assert !Has(self, store, grp(3000, 3)), "rebalance: (3000, 3) was not reclaimed";
  assert Has(self, store, grp(4000, 4)), "rebalance: the live (4000, 4) was deleted";
}

/* The rebalance history with the writer, expiries and one sweep interleaved,
   then a final sweep once every root but the current one has expired and a
   commit has raised the bound. */
fun ScenarioRebalanceExplore(self: machine) {
  var store: machine; var writer: machine; var reaper: machine; var gc: machine;
  var roots: seq[Root];
  var gs: set[Grp];

  roots += (0, rebalanceRoot1());
  store = new Store((objects = rebalanceInitial(), roots = roots));
  writer = new Writer((store = store, driver = self, steps = rebalanceSteps()));
  reaper = new Reaper((store = store, driver = self));
  gc = new GC((rule = WRITER_BOUND, fresh = true, store = store, driver = self));

  send writer, eWriterRun;
  GcSnapshot(gc);
  if ($) { Expire(reaper, 1); }
  GcClassify(gc);
  if ($) { Expire(reaper, 1); }
  GcExecute(gc);
  receive { case eWriterDone: { } }
  Expire(reaper, 5);
  gs += (grp(4000, 4));
  Run(touchWriter(self, store, 4, 4000, grp(4000, 4), gs));
  Sweep(gc);
  assert !Has(self, store, grp(100, 7)), "rebalance explore: the orphan (100, 7) was not reclaimed";
  assert !Has(self, store, grp(800, 9)), "rebalance explore: (800, 9) was not reclaimed";
  assert Has(self, store, grp(4000, 4)), "rebalance explore: the live (4000, 4) was deleted";
}

/* Reset history.
     root 1: first entry g(800, 1), floor 1000; groups 800, 2000
     root 2: retention drops g(800, 1); first entry g(2000, 2), floor 2100
     root 3: a reset installs an empty root at 300
     root 4: first entry n(300, 5), floor 300
     root 5: retention drops n(300, 5); first entry n(600, 6), floor 650
     root 6: retention drops n(600, 6); first entry n(2500, 8), floor 2600
   An orphan group o(100, 7) from an earlier era is below everything. */
fun resetInitial(): set[Grp] {
  var s: set[Grp];
  s += (grp(100, 7));
  s += (grp(800, 1));
  s += (grp(2000, 2));
  return s;
}
fun resetRoots(): seq[Root] {
  var roots: seq[Root];
  var gs: set[Grp];
  gs += (grp(800, 1)); gs += (grp(2000, 2));
  roots += (0, mkRoot(1, 800, 1000, grp(800, 1), LEAD_GROUP, gs, false));
  gs = default(set[Grp]);
  gs += (grp(2000, 2));
  roots += (1, mkRoot(2, 2000, 2100, grp(2000, 2), LEAD_GROUP, gs, false));
  return roots;
}
fun resetSteps(withRoot6: bool): seq[Step] {
  var steps: seq[Step];
  var puts: seq[Grp];
  var gs: set[Grp];
  steps += (0, (puts = puts, root = mkRoot(3, 300, 300, grp(0, 0), LEAD_NONE, gs, true)));
  puts += (0, grp(300, 5));
  gs += (grp(300, 5));
  steps += (1, (puts = puts, root = mkRoot(4, 300, 300, grp(300, 5), LEAD_GROUP, gs, false)));
  puts = default(seq[Grp]); gs = default(set[Grp]);
  puts += (0, grp(600, 6));
  gs += (grp(600, 6));
  steps += (2, (puts = puts, root = mkRoot(5, 600, 650, grp(600, 6), LEAD_GROUP, gs, false)));
  if (withRoot6) {
    puts = default(seq[Grp]); gs = default(set[Grp]);
    puts += (0, grp(2500, 8));
    gs += (grp(2500, 8));
    steps += (3, (puts = puts, root = mkRoot(6, 2500, 2600, grp(2500, 8), LEAD_GROUP, gs, false)));
  }
  return steps;
}

/* Run the reset to root 5, then sweep. Roots 1 and 2, from before the reset,
   are still kept, and the oldest of them starts at 800. OLDEST_ONLY deletes
   everything after the reset below 800, including the live n(600, 6). NO_RECORD
   bounds by the current root's 600 and deletes n(300, 5), which root 4 still
   references. WRITER_BOUND bounds by the lowest kept root, the reset's 300, and
   keeps both. */
fun ScenarioResetThenSweep(self: machine, rule: Rule) {
  var store: machine; var writer: machine; var gc: machine;

  store = new Store((objects = resetInitial(), roots = resetRoots()));
  writer = new Writer((store = store, driver = self, steps = resetSteps(false)));
  gc = new GC((rule = rule, fresh = true, store = store, driver = self));

  Run(writer);
  Sweep(gc);
  assert !Has(self, store, grp(100, 7)), "reset then sweep: the orphan (100, 7) was not reclaimed";
}

/* The sweep reads the current root before the reset, and the reset and its new
   groups land before the LIST. Without a fresh read, the bound comes from the
   old current root, which predates the reset, and GC deletes groups after the
   reset, including the live n(600, 6). */
fun ScenarioResetDuringSweep(self: machine, fresh: bool) {
  var store: machine; var writer: machine; var gc: machine;

  store = new Store((objects = resetInitial(), roots = resetRoots()));
  writer = new Writer((store = store, driver = self, steps = resetSteps(false)));
  gc = new GC((rule = WRITER_BOUND, fresh = fresh, store = store, driver = self));

  GcSnapshot(gc);
  Run(writer);
  GcClassify(gc);
  GcExecute(gc);
  assert Has(self, store, grp(600, 6)), "reset during sweep: the live (600, 6) was deleted";
}

/* The reset history with the writer, expiries and sweeps interleaved. Once
   every root but the current one has expired, and a commit after that has
   raised the bound, a final sweep reclaims every group from before the reset,
   because the new timeline has passed their offsets. */
fun ScenarioResetExplore(self: machine) {
  var store: machine; var writer: machine; var reaper: machine; var gc: machine;
  var gs: set[Grp];

  store = new Store((objects = resetInitial(), roots = resetRoots()));
  writer = new Writer((store = store, driver = self, steps = resetSteps(true)));
  reaper = new Reaper((store = store, driver = self));
  gc = new GC((rule = WRITER_BOUND, fresh = true, store = store, driver = self));

  send writer, eWriterRun;
  GcSnapshot(gc);
  if ($) { Expire(reaper, 1); }
  GcClassify(gc);
  if ($) { Expire(reaper, 2); }
  GcExecute(gc);
  if ($) { Sweep(gc); }
  receive { case eWriterDone: { } }
  Expire(reaper, 10);
  gs += (grp(2500, 8));
  Run(touchWriter(self, store, 7, 2500, grp(2500, 8), gs));
  Sweep(gc);
  assert !Has(self, store, grp(100, 7)), "reset explore: the orphan (100, 7) was not reclaimed";
  assert !Has(self, store, grp(800, 1)), "reset explore: (800, 1) was not reclaimed";
  assert !Has(self, store, grp(2000, 2)), "reset explore: (2000, 2) was not reclaimed";
  assert !Has(self, store, grp(600, 6)), "reset explore: (600, 6) was not reclaimed";
  assert Has(self, store, grp(2500, 8)), "reset explore: the live (2500, 8) was deleted";
}

/* Uncommitted history.
     root 1:  first entry g(800, 1), floor 900; groups 800, 1500
     root 90: a deposed writer's root on root 1, never committed. Its retention
              dropped g(800, 1); first entry g(1500, 2)
     root 2:  the committed child of root 1; adds g(3000, 3), floor 1000
     root 3:  retention drops g(800, 1) and g(1500, 2); first entry g(3000, 3)
   Once root 1 expires, root 90 is the oldest root in the bucket. TWO_ROOTS
   bounds by its 1500 and deletes g(800, 1), which root 2 still references.
   WRITER_BOUND bounds by root 2's 800. */
fun ScenarioUncommitted(self: machine, rule: Rule) {
  var store: machine; var writer: machine; var reaper: machine; var gc: machine;
  var objs: set[Grp];
  var roots: seq[Root];
  var steps: seq[Step];
  var puts: seq[Grp];
  var gs: set[Grp];

  objs += (grp(800, 1)); objs += (grp(1500, 2));
  gs += (grp(800, 1)); gs += (grp(1500, 2));
  roots += (0, mkRoot(1, 800, 900, grp(800, 1), LEAD_GROUP, gs, false));
  store = new Store((objects = objs, roots = roots));

  gs = default(set[Grp]);
  gs += (grp(1500, 2));
  send store, ePutUncommitted, (from = self, root = mkRoot(90, 1500, 1600, grp(1500, 2), LEAD_GROUP, gs, false));
  receive { case eAck: { } }

  puts += (0, grp(3000, 3));
  gs = default(set[Grp]);
  gs += (grp(800, 1)); gs += (grp(1500, 2)); gs += (grp(3000, 3));
  steps += (0, (puts = puts, root = mkRoot(2, 800, 1000, grp(800, 1), LEAD_GROUP, gs, false)));
  gs = default(set[Grp]);
  gs += (grp(3000, 3));
  steps += (1, (puts = default(seq[Grp]), root = mkRoot(3, 3000, 3100, grp(3000, 3), LEAD_GROUP, gs, false)));
  writer = new Writer((store = store, driver = self, steps = steps));
  reaper = new Reaper((store = store, driver = self));
  gc = new GC((rule = rule, fresh = true, store = store, driver = self));

  Run(writer);
  Expire(reaper, 1);
  Sweep(gc);
  Expire(reaper, 1);
  Run(touchWriter(self, store, 4, 3000, grp(3000, 3), gs));
  Sweep(gc);
  assert !Has(self, store, grp(800, 1)), "uncommitted: (800, 1) was not reclaimed";
  assert !Has(self, store, grp(1500, 2)), "uncommitted: (1500, 2) was not reclaimed";
  assert Has(self, store, grp(3000, 3)), "uncommitted: the live (3000, 3) was deleted";
}

machine DriverRebalanceWriterBound { start state Init { entry { ScenarioRebalance(this, WRITER_BOUND); } } }
machine DriverRebalanceFloor { start state Init { entry { ScenarioRebalance(this, FLOOR_AND_LEADING); } } }
machine DriverRebalanceExplore { start state Init { entry { ScenarioRebalanceExplore(this); } } }
machine DriverResetWriterBound { start state Init { entry { ScenarioResetThenSweep(this, WRITER_BOUND); } } }
machine DriverResetNoRecord { start state Init { entry { ScenarioResetThenSweep(this, NO_RECORD); } } }
machine DriverResetOldestOnly { start state Init { entry { ScenarioResetThenSweep(this, OLDEST_ONLY); } } }
machine DriverResetFreshHead { start state Init { entry { ScenarioResetDuringSweep(this, true); } } }
machine DriverResetSnapshotHead { start state Init { entry { ScenarioResetDuringSweep(this, false); } } }
machine DriverResetExplore { start state Init { entry { ScenarioResetExplore(this); } } }
machine DriverUncommittedWriterBound { start state Init { entry { ScenarioUncommitted(this, WRITER_BOUND); } } }
machine DriverUncommittedTwoRoots { start state Init { entry { ScenarioUncommitted(this, TWO_ROOTS); } } }

/* HOLD + anti-vacuity: the kilo-group root 2 references is kept; the orphan is
   reclaimed at once and the dropped groups once their roots expire. */
test tcRebalanceWriterBound [main = DriverRebalanceWriterBound]:
  assert HistoryKept in { DriverRebalanceWriterBound, Store, Writer, Reaper, GC };

/* GATE (MUST fail): today's rule on two roots. The kilo-group k(800, 9) is below
   root 1's floor and is neither root's leading group, so GC deletes it while
   root 2 references it. */
test tcRebalanceFloor [main = DriverRebalanceFloor]:
  assert HistoryKept in { DriverRebalanceFloor, Store, Writer, Reaper, GC };

/* HOLD: the rebalance history with commits and expiries interleaved into a sweep. */
test tcRebalanceExplore [main = DriverRebalanceExplore]:
  assert HistoryKept in { DriverRebalanceExplore, Store, Writer, Reaper, GC };

/* HOLD + anti-vacuity: after a reset, with roots from before it still kept,
   every kept root's groups are kept, and the orphan below the bound is
   reclaimed. */
test tcResetWriterBound [main = DriverResetWriterBound]:
  assert HistoryKept in { DriverResetWriterBound, Store, Writer, GC };

/* GATE (MUST fail): a bound from the oldest and current roots without the
   record of resets deletes a group that a kept root after the reset
   references. */
test tcResetNoRecord [main = DriverResetNoRecord]:
  assert HistoryKept in { DriverResetNoRecord, Store, Writer, GC };

/* GATE (MUST fail): a bound from the oldest root alone deletes groups after a
   reset. */
test tcResetOldestOnly [main = DriverResetOldestOnly]:
  assert HistoryKept in { DriverResetOldestOnly, Store, Writer, GC };

/* HOLD: a reset during the sweep, with the current root read again before each
   delete. */
test tcResetFreshHead [main = DriverResetFreshHead]:
  assert HistoryKept in { DriverResetFreshHead, Store, Writer, GC };

/* GATE (MUST fail): the same with the current root from the sweep's snapshot. */
test tcResetSnapshotHead [main = DriverResetSnapshotHead]:
  assert HistoryKept in { DriverResetSnapshotHead, Store, Writer, GC };

/* HOLD + anti-vacuity: the reset history with commits, expiries and sweeps
   interleaved. Every group from before the reset is reclaimed in the end. */
test tcResetExplore [main = DriverResetExplore]:
  assert HistoryKept in { DriverResetExplore, Store, Writer, Reaper, GC };

/* HOLD + anti-vacuity: an uncommitted root is the oldest root in the bucket, and
   the writer's bound keeps the groups of the kept root after its parent. */
test tcUncommittedWriterBound [main = DriverUncommittedWriterBound]:
  assert HistoryKept in { DriverUncommittedWriterBound, Store, Writer, Reaper, GC };

/* GATE (MUST fail): a bound from the oldest root in the bucket uses the
   uncommitted root's first entry and deletes a group root 2 references. */
test tcUncommittedTwoRoots [main = DriverUncommittedTwoRoots]:
  assert HistoryKept in { DriverUncommittedTwoRoots, Store, Writer, Reaper, GC };
