/* A remote reader on R2's node (`rabbitmq_stream_s3_remote_reader` and the
   tier handoff in `rabbitmq_stream_s3_log_reader`), reading from offset 0.

   It takes the manifest from its node's cache, walks it entry by entry,
   fetches groups and fragments, and delivers chunks in order. When it reaches
   the end of the manifest, it refreshes the manifest from the cache, as the
   real reader does when its iterator is exhausted, and continues if the
   manifest has grown. Otherwise it hands off to the node's local log.

   With `readerEpochOnExhausted`, that refresh checks the last delivered chunk
   against the refreshed manifest's epoch history and fails if it is not on
   that timeline.

   On a 404, the code before reconciliation refreshed the manifest from the
   cache and skipped every fragment that starts at or below the missing one. With
   `readerCheckOn404`, it instead checks that the last delivered chunk is on
   the refreshed manifest's timeline, fails if not, and otherwise continues at
   its position. With `readerCheckOnHandoff`, it checks the last delivered
   chunk against the local log before reading it. */
machine Reader {
  var cfg: Config;
  var store: machine;
  var cache: machine;
  var members: machine;
  var m: Manifest;
  var rev: int;
  var pos: int;
  var last: Chunk;
  var hasLast: bool;
  var retries: int;
  var stepsLeft: int;
  var fetched: Obj;
  var failed: bool;

  start state Remote {
    entry (init: (cfg: Config, store: machine, cache: machine, members: machine)) {
      var e: Entry;
      var obj: Obj;
      var found: bool;
      var i: int;
      var c: Chunk;

      cfg = init.cfg;
      store = init.store;
      cache = init.cache;
      members = init.members;
      ReadCache();
      pos = 0;
      stepsLeft = 20;

      while (stepsLeft > 0) {
        stepsLeft = stepsLeft - 1;
        if (pos >= m.n) {
          /* The iterator is exhausted: refresh from the cache and continue
             if the manifest has grown, otherwise hand off. */
          ReadCache();
          if (cfg.readerEpochOnExhausted && hasLast && !OnEpochList(m.epochs, last)) {
            goto Failed;
          }
          if (pos >= m.n) {
            goto Handoff;
          }
          announce eReaderExtended;
        }
        i = Covering(m.entries, pos);
        e = m.entries[i];
        if (e.isGroup) {
          found = Fetch(e.uid);
          if (!found) {
            On404(e.offset);
            if (failed) { goto Failed; }
            continue;
          }
          obj = fetched;
          i = Covering(obj.children, pos);
          e = obj.children[i];
        }
        found = Fetch(e.uid);
        if (!found) {
          On404(e.offset);
          if (failed) { goto Failed; }
          continue;
        }
        foreach (c in fetched.chunks) {
          if (c.id >= pos) {
            Deliver(c);
          }
        }
      }
      goto Done;
    }
  }

  state Handoff {
    entry {
      var hist: seq[Chunk];
      var lf: int;
      send members, eGetLog, (from = this, member = 2);
      receive {
        case eLog: (p: (hist: seq[Chunk], lf: int)) {
          hist = p.hist;
          lf = p.lf;
        }
      }
      if (cfg.readerCheckOnHandoff && hasLast) {
        if (!(last.id >= lf && last.id < sizeof(hist) && hist[last.id] == last)) {
          goto Failed;
        }
      }
      if (pos < lf) { goto Done; }
      while (pos < sizeof(hist)) {
        Deliver(hist[pos]);
      }
      goto Done;
    }
  }

  state Failed {
    entry { announce eReaderFailed; }
    ignore eCacheState, eFetchResult, eLog;
  }

  state Done {
    ignore eCacheState, eFetchResult, eLog;
  }

  fun Fetch(uid: int): bool {
    var found: bool;
    send store, eFetch, (from = this, uid = uid);
    receive {
      case eFetchResult: (p: (found: bool, obj: Obj)) {
        found = p.found;
        fetched = p.obj;
      }
    }
    return found;
  }

  fun ReadCache() {
    send cache, eReadCache, this;
    receive {
      case eCacheState: (p: (epoch: int, rev: int, m: Manifest)) {
        m = p.m;
        rev = p.rev;
      }
    }
  }

  fun Deliver(c: Chunk) {
    announce eDeliver, c;
    last = c;
    hasLast = true;
    pos = c.id + 1;
  }

  /* `missing` is the offset of the entry that returned 404. */
  fun On404(missing: int) {
    var prevRev: int;
    var flat: seq[Entry];
    var e: Entry;
    var child: Entry;
    var next: int;
    announce eReader404;
    prevRev = rev;
    ReadCache();
    if (cfg.readerCheckOn404) {
      if (cfg.readerEpochOn404 && hasLast && !OnEpochList(m.epochs, last)) {
        failed = true;
      } else if (rev == prevRev) {
        retries = retries + 1;
        if (retries > 3) { failed = true; }
      }
      return;
    }
    /* The current code: continue at the first fragment that starts after the
       missing one, or at the end of the manifest. */
    next = m.n;
    foreach (e in m.entries) {
      if (e.isGroup) {
        if (Fetch(e.uid)) {
          foreach (child in fetched.children) {
            flat += (sizeof(flat), child);
          }
        }
      } else {
        flat += (sizeof(flat), e);
      }
    }
    foreach (e in flat) {
      if (e.offset > missing && e.offset < next) {
        next = e.offset;
      }
    }
    if (next > pos) {
      pos = next;
    }
  }
}
