/* The new leader's replica reader carrying out the truncation after chunk 2,
   then uploading the new timeline's chunks 3..7 as fragment F3.

   The truncation writes the prefix of F1 (chunk 2) and a new group holding
   F0 and the prefix, commits the root, syncs every node's cache, and deletes
   G1, F1 and F2. Each cache stores the manifest and its epoch together. With
   `deleteAfterCommit` off, the deletes happen before the commit. With
   `rewriteSpanning` off, the new group keeps F1 as it is. */
machine Writer {
  var cfg: Config;
  var store: machine;
  var caches: seq[machine];
  var rev: int;

  start state Run {
    entry (init: (cfg: Config, store: machine, caches: seq[machine])) {
      var m: Manifest;
      var g: seq[Entry];
      var f1prefix: seq[Chunk];
      var epochs: seq[Chunk];
      var none: seq[Entry];
      var noChunks: seq[Chunk];

      cfg = init.cfg;
      store = init.store;
      caches = init.caches;

      send store, eGetRoot, this;
      receive { case eRoot: (p: (rev: int, m: Manifest)) { rev = p.rev; } }

      g += (0, (offset = 0, uid = UidF0(), isGroup = false));
      if (cfg.rewriteSpanning) {
        f1prefix += (0, (id = 2, epoch = 1));
        Put(UidF1Prefix(), (isGroup = false, chunks = f1prefix, children = none));
        g += (1, (offset = 2, uid = UidF1Prefix(), isGroup = false));
      } else {
        g += (1, (offset = 2, uid = UidF1(), isGroup = false));
      }
      Put(UidG1New(), (isGroup = true, chunks = noChunks, children = g));

      epochs += (0, (id = 2, epoch = 1));
      m = (f = 0, n = 3, entries = default(seq[Entry]), epochs = epochs);
      m.entries += (0, (offset = 0, uid = UidG1New(), isGroup = true));

      if (!cfg.deleteAfterCommit) {
        DeleteRemoved();
      }
      if (!Commit(m)) { return; }
      if (cfg.deleteAfterCommit) {
        DeleteRemoved();
      }

      Put(UidF3(), (isGroup = false, chunks = Range(3, 8, 2), children = none));
      m.entries += (1, (offset = 3, uid = UidF3(), isGroup = false));
      m.n = 8;
      m.epochs += (1, (id = 7, epoch = 2));
      Commit(m);
    }
  }

  fun Put(uid: int, obj: Obj) {
    send store, ePut, (from = this, uid = uid, obj = obj);
    receive { case ePutAck: { } }
  }

  fun DeleteRemoved() {
    var uids: seq[int];
    var u: int;
    uids += (0, UidG1());
    if (cfg.rewriteSpanning) {
      uids += (1, UidF1());
    }
    uids += (sizeof(uids), UidF2());
    foreach (u in uids) {
      send store, eDelete, (from = this, uid = u);
      receive { case eDeleteAck: { } }
    }
  }

  /* Commit, then send every cache its sync, which it applies when scheduled. */
  fun Commit(m: Manifest): bool {
    var ok: bool;
    var i: int;
    send store, eCas, (from = this, rev = rev, m = m);
    receive { case eCasResult: (b: bool) { ok = b; } }
    if (!ok) { return false; }
    rev = rev + 1;
    i = 0;
    while (i < sizeof(caches)) {
      send caches[i], eSync, (epoch = 2, rev = rev, m = m);
      i = i + 1;
    }
    return true;
  }
}
