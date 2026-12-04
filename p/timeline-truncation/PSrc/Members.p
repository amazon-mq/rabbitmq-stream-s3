/* The three members' local logs: the leader L (index 0) and replicas R1 (1)
   and R2 (2), all in epoch 2. Each member's node has a manifest cache.

   Actions, chosen nondeterministically:

   - Manifest-driven local retention on a member: read the node's cache and
     trim local chunks below the manifest's last chunk, keeping the last local
     chunk. With the epoch check for that member's role, only when the cache
     was written in epoch 2
   - R2 connects to the leader: it is truncated to the last common chunk (2)
     and receives chunks 3..7 */
machine Members {
  var cfg: Config;
  var caches: seq[machine];
  var hists: seq[seq[Chunk]];
  var lfs: seq[int];
  var connected: bool;
  var stepsLeft: int;

  start state Running {
    entry (init: (cfg: Config, caches: seq[machine])) {
      var c: Chunk;
      var i: int;
      cfg = init.cfg;
      caches = init.caches;
      hists += (0, NewTimeline());
      hists += (1, NewTimeline());
      hists += (2, Range(0, 5, 1));
      i = 0;
      while (i < 3) {
        lfs += (i, 0);
        foreach (c in hists[i]) {
          announce eCopy, c;
        }
        i = i + 1;
      }
      connected = false;
      stepsLeft = cfg.steps;
      send this, eStep;
    }

    on eStep do {
      var a: int;
      if (stepsLeft > 0) {
        stepsLeft = stepsLeft - 1;
        a = choose(4);
        if (a < 3) {
          Retention(a);
        } else {
          Connect();
        }
        send this, eStep;
      }
    }

    on eGetLog do (p: (from: machine, member: int)) {
      send p.from, eLog, (hist = hists[p.member], lf = lfs[p.member]);
    }
  }

  fun Retention(i: int) {
    var epoch: int;
    var m: Manifest;
    send caches[i], eReadCache, this;
    receive {
      case eCacheState: (p: (epoch: int, rev: int, m: Manifest)) {
        epoch = p.epoch;
        m = p.m;
      }
    }
    if (i == 0 && cfg.leaderEpochCheck && epoch != 2) { return; }
    if (i != 0 && cfg.replicaEpochCheck && epoch != 2) { return; }
    while (lfs[i] < sizeof(hists[i]) - 1 && lfs[i] < m.n - 1) {
      announce eTrim, (member = i, chunk = hists[i][lfs[i]]);
      lfs[i] = lfs[i] + 1;
    }
  }

  fun Connect() {
    var h: seq[Chunk];
    var c: Chunk;
    var i: int;
    if (connected) { return; }
    connected = true;
    h = NewTimeline();
    /* The common prefix (0..2) stays and the old chunks 3..4 are truncated.
       If retention had trimmed past the common prefix, the log restarts at 3. */
    if (lfs[2] > 3) { lfs[2] = 3; }
    i = 3;
    while (i < sizeof(h)) {
      announce eCopy, h[i];
      i = i + 1;
    }
    hists[2] = h;
  }
}
