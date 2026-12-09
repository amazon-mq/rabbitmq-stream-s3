/* S3 and Khepri for one stream. Every operation is atomic. Kept roots are in
   commit order: the first is the oldest kept root and the last is the current
   root. Expiring the oldest root stands for the grace period passing for it; the
   current root never expires.

   A commit fills in the root's record of resets and its historyFirst from the
   roots still kept, as the writer does: the writer deletes old roots itself, so
   it drops a reset from the record, and raises historyFirst, only once the
   roots involved are gone. The oldest root read by GC is the oldest root object
   in the bucket, which may be one that was never committed. */
machine Store {
  var objects: set[Grp];
  var kept: seq[Root];
  var bucket: seq[Root];

  start state Serving {
    entry (init: (objects: set[Grp], roots: seq[Root])) {
      var i: int;
      objects = init.objects;
      while (i < sizeof(init.roots)) {
        commit(init.roots[i]);
        i = i + 1;
      }
    }

    on ePutGroup do (p: (from: machine, g: Grp)) {
      objects += (p.g);
      send p.from, eAck;
    }

    on eCommit do (p: (from: machine, root: Root)) {
      commit(p.root);
      send p.from, eAck;
    }

    on ePutUncommitted do (p: (from: machine, root: Root)) {
      bucket += (sizeof(bucket), p.root);
      send p.from, eAck;
    }

    on eExpireOldest do (p: (from: machine)) {
      var i: int;
      if (sizeof(kept) > 1) {
        announce eRootExpired, kept[0];
        while (i < sizeof(bucket)) {
          if (bucket[i].id == kept[0].id) {
            bucket -= (i);
            break;
          }
          i = i + 1;
        }
        kept -= (0);
      }
      send p.from, eAck;
    }

    on eDeleteGroup do (p: (from: machine, g: Grp)) {
      if (p.g in objects) {
        objects -= (p.g);
        announce eGroupDeleted, p.g;
      }
      send p.from, eAck;
    }

    on eReadOldest do (p: (from: machine)) {
      send p.from, eRootResult, bucket[0];
    }

    on eReadHead do (p: (from: machine)) {
      send p.from, eRootResult, kept[sizeof(kept) - 1];
    }

    on eListGroups do (p: (from: machine)) {
      send p.from, eGroupList, objects;
    }

    on eHasGroup do (p: (from: machine, g: Grp)) {
      send p.from, eHasResult, (p.g in objects);
    }
  }

  fun commit(root: Root) {
    var r: Root;
    var i: int;
    r = root;
    r.resets = default(seq[int]);
    r.historyFirst = r.first;
    while (i < sizeof(kept)) {
      if (kept[i].reset) {
        r.resets += (sizeof(r.resets), kept[i].first);
      }
      r.historyFirst = minInt(r.historyFirst, kept[i].first);
      i = i + 1;
    }
    if (r.reset) {
      r.resets += (sizeof(r.resets), r.first);
    }
    kept += (sizeof(kept), r);
    bucket += (sizeof(bucket), r);
    announce eRootCommitted, r;
  }
}
