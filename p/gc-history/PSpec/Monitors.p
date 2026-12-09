/* GC must never delete a group the current root references, and must keep the
   history readable: a group referenced by any kept root stays until that root
   expires. */
spec HistoryKept observes eRootCommitted, eRootExpired, eGroupDeleted {
  var kept: seq[Root];

  start state Watching {
    on eRootCommitted do (r: Root) {
      kept += (sizeof(kept), r);
    }

    on eRootExpired do (r: Root) {
      assert sizeof(kept) > 1 && kept[0].id == r.id,
        format("model error: root {0} expired out of order", r.id);
      kept -= (0);
    }

    on eGroupDeleted do (g: Grp) {
      var i: int;
      assert !(g in kept[sizeof(kept) - 1].groups),
        format("Live violated: deleted group ({0}, {1}) of the current root {2}",
          g.offset, g.uid, kept[sizeof(kept) - 1].id);
      while (i < sizeof(kept)) {
        assert !(g in kept[i].groups),
          format("History violated: deleted group ({0}, {1}) of kept root {2}",
            g.offset, g.uid, kept[i].id);
        i = i + 1;
      }
    }
  }
}
