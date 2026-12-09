/* The orphan GC sweep for group objects, with a manifest history.

     1. eGcSnapshot - read the oldest kept root and the current root
     2. eGcClassify - LIST group objects and keep those the rule allows deleting
     3. eGcExecute  - for each candidate, check the rule again and delete

   WRITER_BOUND needs only the current root. The other rules also read the
   oldest root object in the bucket, which GC cannot tell apart from one that
   was never committed.

   A reset can lower the current root's bound after the snapshot, so fresh
   re-reads the current root before each delete, as still_dangling/1 does with
   the cached manifest, and then the oldest root. Without fresh, the snapshot is
   used. */
machine GC {
  var rule: Rule;
  var fresh: bool;
  var store: machine;
  var driver: machine;
  var oldest: Root;
  var headSnap: Root;
  var candidates: seq[Grp];

  start state Idle {
    entry (init: (rule: Rule, fresh: bool, store: machine, driver: machine)) {
      rule = init.rule;
      fresh = init.fresh;
      store = init.store;
      driver = init.driver;
    }

    on eGcSnapshot do {
      send store, eReadOldest, (from = this,);
      receive { case eRootResult: (r: Root) { oldest = r; } }
      send store, eReadHead, (from = this,);
      receive { case eRootResult: (r: Root) { headSnap = r; } }
      send driver, eGcSnapshotDone;
    }

    on eGcClassify do {
      var objs: set[Grp];
      var g: Grp;
      candidates = default(seq[Grp]);
      send store, eListGroups, (from = this,);
      receive { case eGroupList: (s: set[Grp]) { objs = s; } }
      foreach (g in objs) {
        if (deletable(rule, g, oldest, headSnap)) {
          candidates += (sizeof(candidates), g);
        }
      }
      send driver, eGcClassifyDone;
    }

    on eGcExecute do {
      var i: int;
      var head: Root;
      var old: Root;
      while (i < sizeof(candidates)) {
        head = headSnap;
        old = oldest;
        if (fresh) {
          send store, eReadHead, (from = this,);
          receive { case eRootResult: (r: Root) { head = r; } }
          send store, eReadOldest, (from = this,);
          receive { case eRootResult: (r: Root) { old = r; } }
        }
        if (deletable(rule, candidates[i], old, head)) {
          send store, eDeleteGroup, (from = this, g = candidates[i]);
          receive { case eAck: { } }
        }
        i = i + 1;
      }
      send driver, eGcExecuteDone;
    }
  }
}
