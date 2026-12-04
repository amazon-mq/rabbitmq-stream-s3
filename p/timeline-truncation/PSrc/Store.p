/* The remote tier: the committed root, as a register written by revision, and
   the objects by UID. Each commit is announced with the objects the root
   reaches and the chunks they hold, in order. */
machine Store {
  var rev: int;
  var root: Manifest;
  var objects: map[int, Obj];

  start state Serving {
    entry (init: (root: Manifest, objects: map[int, Obj])) {
      rev = 0;
      root = init.root;
      objects = init.objects;
      AnnounceCommit();
    }
    on eGetRoot do (from: machine) {
      send from, eRoot, (rev = rev, m = root);
    }
    on ePut do (p: (from: machine, uid: int, obj: Obj)) {
      objects[p.uid] = p.obj;
      send p.from, ePutAck;
    }
    on eCas do (p: (from: machine, rev: int, m: Manifest)) {
      if (p.rev == rev) {
        rev = rev + 1;
        root = p.m;
        AnnounceCommit();
        send p.from, eCasResult, true;
      } else {
        send p.from, eCasResult, false;
      }
    }
    on eDelete do (p: (from: machine, uid: int)) {
      if (p.uid in objects) {
        objects -= (p.uid);
      }
      announce eDeleted, p.uid;
      send p.from, eDeleteAck;
    }
    on eFetch do (p: (from: machine, uid: int)) {
      var empty: Obj;
      if (p.uid in objects) {
        send p.from, eFetchResult, (found = true, obj = objects[p.uid]);
      } else {
        send p.from, eFetchResult, (found = false, obj = empty);
      }
    }
  }

  fun AnnounceCommit() {
    var uids: set[int];
    var chunks: seq[Chunk];
    var e: Entry;
    var child: Entry;
    var c: Chunk;
    foreach (e in root.entries) {
      uids += (e.uid);
      if (e.isGroup) {
        if (e.uid in objects) {
          foreach (child in objects[e.uid].children) {
            uids += (child.uid);
            if (child.uid in objects) {
              foreach (c in objects[child.uid].chunks) {
                chunks += (sizeof(chunks), c);
              }
            }
          }
        }
      } else if (e.uid in objects) {
        foreach (c in objects[e.uid].chunks) {
          chunks += (sizeof(chunks), c);
        }
      }
    }
    announce eCommitted, (rev = rev, m = root, uids = uids, chunks = chunks);
  }
}

/* A node's manifest cache (`rabbitmq_stream_s3_manifest_replica`). It stores
   the manifest with the epoch of the writer that produced it, and ignores a
   sync older than the one it holds. */
machine Cache {
  var epoch: int;
  var rev: int;
  var m: Manifest;

  start state Serving {
    entry (init: (epoch: int, rev: int, m: Manifest)) {
      epoch = init.epoch;
      rev = init.rev;
      m = init.m;
    }
    on eSync do (p: (epoch: int, rev: int, m: Manifest)) {
      if (p.rev > rev) {
        epoch = p.epoch;
        rev = p.rev;
        m = p.m;
      }
    }
    on eReadCache do (from: machine) {
      send from, eCacheState, (epoch = epoch, rev = rev, m = m);
    }
  }
}
