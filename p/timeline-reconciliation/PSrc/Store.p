/* The committed manifest: the Khepri pointer and the root it names, as one
   register. A write succeeds only if the revision matches and the epoch is at
   least the stored epoch, which is the fence `writer-fencing` verifies. Every
   successful write is announced, so the monitors see each committed state. */
machine Store {
  var rev: int;
  var epoch: int;
  var m: Manifest;

  start state Serving {
    entry {
      rev = 0;
      epoch = 0;
      m = (f = 0, n = 0, chunks = default(seq[Chunk]));
    }
    on eStoreRead do (from: machine) {
      send from, eStoreState, (rev = rev, epoch = epoch, m = m);
    }
    on eStoreCas do (p: (from: machine, rev: int, epoch: int, m: Manifest,
                         reason: Reason, removed: seq[Chunk], isReset: bool, lf: int)) {
      if (p.rev == rev && p.epoch >= epoch) {
        rev = rev + 1;
        epoch = p.epoch;
        m = p.m;
        announce eCommitted, (epoch = p.epoch, m = p.m, reason = p.reason,
                              removed = p.removed, isReset = p.isReset, lf = p.lf);
        send p.from, eCasResult, true;
      } else {
        send p.from, eCasResult, false;
      }
    }
  }
}
