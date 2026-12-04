/* Three Osiris members, the stream coordinator's elections, and the faults
   that let a new leader diverge from committed history.

   - Writes are appended by the leader and copied to connected replicas in
     order. A chunk is committed once a replica has acknowledged it in the
     current epoch, as `osiris_writer` resets the committed chunk ID to -1 on
     start
   - Writes are not synced until a sync step. A crash truncates a member to
     its synced prefix. If that leaves its log empty, the member restarts at
     offset 0, as `osiris_log:init/1` does for a writer whose only segment has
     no valid chunk
   - A wipe removes a member's data
   - An election stops every member, takes the tails of a quorum, and elects
     the highest `{Epoch, LastChunkId}`, with an empty tail last
     (`select_leader/2`). A replica that connects is truncated to its longest
     common prefix with the leader, or emptied at the leader's first offset
     when that prefix does not reach the leader's log
   - Local retention driven by the manifest trims the leader's log below the
     manifest's `next_offset`, always keeping the last chunk and the
     manifest's last chunk, so that the leader's log overlaps the manifest. User retention
     trims the leader's oldest chunk regardless
   - The replica reader for an epoch starts as a separate step after the
     election, as the real process starts after the member. Until it does,
     the previous epoch's reader may still be running */

type Member = (hist: seq[Chunk], lf: int, synced: int, connected: bool);

machine Cluster {
  var cfg: Config;
  var store: machine;
  var members: seq[Member];
  var epoch: int;
  var leader: int;
  var committedLen: int;
  var gatePassed: bool;
  var readerStarted: bool;
  var stepsLeft: int;
  var scriptPos: int;

  start state Running {
    entry (init: (cfg: Config, store: machine)) {
      var i: int;
      cfg = init.cfg;
      store = init.store;
      i = 0;
      while (i < 3) {
        members += (i, (hist = default(seq[Chunk]), lf = 0, synced = 0, connected = true));
        i = i + 1;
      }
      epoch = 1;
      leader = 0;
      committedLen = 0;
      gatePassed = false;
      readerStarted = false;
      stepsLeft = cfg.steps;
      announce eLeaderHist, (epoch = epoch, hist = members[leader].hist);
      StartReader();
      send this, eStep;
    }

    on eStep do {
      if (stepsLeft > 0) {
        stepsLeft = stepsLeft - 1;
        DoAction();
        send this, eStep;
      }
    }

    on eGetLeaderLog do (p: (from: machine, epoch: int)) {
      if (p.epoch == epoch && leader != -1) {
        send p.from, eLeaderLog, (ok = true, hist = members[leader].hist, lf = members[leader].lf);
      } else {
        send p.from, eLeaderLog, (ok = false, hist = default(seq[Chunk]), lf = 0);
      }
    }

    on eGetCommitted do (p: (from: machine, epoch: int, from_n: int)) {
      var limit: int;
      var h: seq[Chunk];
      if (p.epoch != epoch || leader == -1) {
        send p.from, eCommittedChunks, (ok = false, gap = false, chunks = default(seq[Chunk]));
        return;
      }
      h = members[leader].hist;
      if (p.from_n < members[leader].lf || p.from_n > sizeof(h)) {
        send p.from, eCommittedChunks, (ok = true, gap = true, chunks = default(seq[Chunk]));
        return;
      }
      limit = committedLen;
      if (cfg.uploadUncommitted) {
        limit = sizeof(h);
      }
      if (limit > sizeof(h)) {
        limit = sizeof(h);
      }
      if (p.from_n >= limit) {
        send p.from, eCommittedChunks, (ok = true, gap = false, chunks = default(seq[Chunk]));
      } else {
        send p.from, eCommittedChunks, (ok = true, gap = false, chunks = Slice(h, p.from_n, limit));
      }
    }

    on eReconciled do (e: int) {
      if (e == epoch) {
        gatePassed = true;
      }
    }
  }

  /* Actions: 0 write, 1 replicate, 2 connect, 3 sync, 4 crash, 5 wipe,
     6 elect, 7 local retention, 8 user retention, 9 start the reader,
     10 nothing. A driver's script runs first, then actions are chosen
     nondeterministically. */
  fun DoAction() {
    var a: int;
    var i: int;
    i = -1;
    if (scriptPos < sizeof(cfg.script)) {
      a = cfg.script[scriptPos].a;
      i = cfg.script[scriptPos].i;
      scriptPos = scriptPos + 1;
    } else {
      a = choose(10);
    }
    if (i == -1) { i = choose(3); }
    if (a == 0) { Write(); }
    else if (a == 1) { Replicate(); }
    else if (a == 2) { Connect(); }
    else if (a == 3) { Sync(i); }
    else if (a == 4) { if (cfg.crashes) { Crash(i); } }
    else if (a == 5) { if (cfg.wipes) { Wipe(i); } }
    else if (a == 6) { Elect(); }
    else if (a == 7) { LocalRetention(); }
    else if (a == 8) { if (cfg.userRetention) { UserRetention(); } }
    else if (a == 9) { StartReader(); }
  }

  fun AnnounceLeader() {
    announce eLeaderHist, (epoch = epoch, hist = members[leader].hist);
  }

  fun Write() {
    if (leader == -1) { return; }
    members[leader].hist += (sizeof(members[leader].hist),
                             (id = sizeof(members[leader].hist), epoch = epoch));
    AnnounceLeader();
  }

  fun PickReplica(needConnected: bool): int {
    var cands: seq[int];
    var i: int;
    i = 0;
    while (i < 3) {
      if (i != leader && members[i].connected == needConnected) {
        if (!needConnected || sizeof(members[i].hist) < sizeof(members[leader].hist)) {
          cands += (sizeof(cands), i);
        }
      }
      i = i + 1;
    }
    if (sizeof(cands) == 0) { return -1; }
    return cands[choose(sizeof(cands))];
  }

  fun Replicate() {
    var r: int;
    var len: int;
    if (leader == -1) { return; }
    r = PickReplica(true);
    if (r == -1) { return; }
    len = sizeof(members[r].hist);
    members[r].hist += (len, members[leader].hist[len]);
    if (len + 1 > committedLen) {
      committedLen = len + 1;
    }
  }

  fun Connect() {
    var r: int;
    var lcp: int;
    var lh: seq[Chunk];
    var rh: seq[Chunk];
    if (leader == -1) { return; }
    r = PickReplica(false);
    if (r == -1) { return; }
    lh = members[leader].hist;
    rh = members[r].hist;
    lcp = 0;
    while (lcp < sizeof(lh) && lcp < sizeof(rh) && lh[lcp] == rh[lcp]) {
      lcp = lcp + 1;
    }
    if (lcp < members[leader].lf) {
      members[r] = (hist = Slice(lh, 0, members[leader].lf), lf = members[leader].lf,
                    synced = members[leader].lf, connected = true);
    } else {
      members[r].hist = Slice(rh, 0, lcp);
      if (members[r].lf > lcp) { members[r].lf = lcp; }
      if (members[r].synced > lcp) { members[r].synced = lcp; }
      members[r].connected = true;
      if (lcp > committedLen) { committedLen = lcp; }
    }
  }

  fun Sync(i: int) {
    members[i].synced = sizeof(members[i].hist);
  }

  fun Crash(i: int) {
    if (members[i].synced <= members[i].lf) {
      members[i] = (hist = default(seq[Chunk]), lf = 0, synced = 0, connected = false);
    } else {
      members[i].hist = Slice(members[i].hist, 0, members[i].synced);
      members[i].connected = false;
    }
    if (i == leader) { leader = -1; }
  }

  fun Wipe(i: int) {
    members[i] = (hist = default(seq[Chunk]), lf = 0, synced = 0, connected = false);
    if (i == leader) { leader = -1; }
  }

  /* `osiris` tail: the last local chunk, or none for an empty local log. */
  fun Better(a: int, b: int): int {
    var ae: bool;
    var be: bool;
    var la: Chunk;
    var lb: Chunk;
    ae = members[a].lf == sizeof(members[a].hist);
    be = members[b].lf == sizeof(members[b].hist);
    if (ae && be) { return 0; }
    if (ae) { return -1; }
    if (be) { return 1; }
    la = members[a].hist[sizeof(members[a].hist) - 1];
    lb = members[b].hist[sizeof(members[b].hist) - 1];
    if (la.epoch != lb.epoch) {
      if (la.epoch > lb.epoch) { return 1; }
      return -1;
    }
    if (la.id > lb.id) { return 1; }
    if (la.id < lb.id) { return -1; }
    return 0;
  }

  fun Elect() {
    var excluded: int;
    var best: seq[int];
    var i: int;
    var c: int;
    /* A quorum of two or three members reports its tail. */
    excluded = choose(4);
    i = 0;
    while (i < 3) {
      if (i != excluded) {
        if (sizeof(best) == 0) {
          best += (0, i);
        } else {
          c = Better(i, best[0]);
          if (c > 0) {
            best = default(seq[int]);
            best += (0, i);
          } else if (c == 0) {
            best += (sizeof(best), i);
          }
        }
      }
      i = i + 1;
    }
    epoch = epoch + 1;
    leader = best[choose(sizeof(best))];
    i = 0;
    while (i < 3) {
      members[i].connected = (i == leader);
      i = i + 1;
    }
    committedLen = 0;
    gatePassed = false;
    readerStarted = false;
    AnnounceLeader();
  }

  fun StartReader() {
    if (leader == -1 || readerStarted) { return; }
    readerStarted = true;
    new ReplicaReader((cfg = cfg, epoch = epoch, cluster = this, store = store));
  }

  fun ReadStore(): Manifest {
    var m: Manifest;
    send store, eStoreRead, this;
    receive {
      case eStoreState: (s: (rev: int, epoch: int, m: Manifest)) { m = s.m; }
    }
    return m;
  }

  fun LocalRetention() {
    var m: Manifest;
    var h: seq[Chunk];
    if (leader == -1) { return; }
    if (cfg.retentionGate && !gatePassed) { return; }
    m = ReadStore();
    h = members[leader].hist;
    while (members[leader].lf < sizeof(h) - 1 && members[leader].lf < m.n - 1) {
      announce eLeaderTrim, (epoch = epoch, chunk = h[members[leader].lf], m = m);
      members[leader].lf = members[leader].lf + 1;
    }
  }

  fun UserRetention() {
    if (leader == -1) { return; }
    if (members[leader].lf < sizeof(members[leader].hist) - 1) {
      members[leader].lf = members[leader].lf + 1;
    }
  }
}
