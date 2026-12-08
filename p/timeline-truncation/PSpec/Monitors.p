/* Safety monitors, judged against the fixed old and new timelines. */

/* No object that the committed root reaches is ever deleted. */
spec NoDanglingReference observes eCommitted, eDeleted {
  var live: set[int];

  start state Watching {
    on eCommitted do (p: (rev: int, m: Manifest, uids: set[int], chunks: seq[Chunk])) {
      live = p.uids;
    }
    on eDeleted do (uid: int) {
      assert !(uid in live),
        format("NoDanglingReference violated: object {0} was deleted while the committed manifest references it", uid);
    }
  }
}

/* Every manifest the new leader commits covers `[f, n)` with exactly the
   chunks of the new timeline. */
spec Agreement observes eCommitted {
  start state Watching {
    on eCommitted do (p: (rev: int, m: Manifest, uids: set[int], chunks: seq[Chunk])) {
      var i: int;
      if (p.rev == 0) { return; }
      assert sizeof(p.chunks) == p.m.n - p.m.f,
        format("Agreement violated: the manifest at revision {0} covers [{1}, {2}) but its objects hold {3} chunks",
          p.rev, p.m.f, p.m.n, sizeof(p.chunks));
      i = 0;
      while (i < sizeof(p.chunks)) {
        assert p.chunks[i].id == p.m.f + i && OnTimeline(NewTimeline(), p.chunks[i]),
          format("Agreement violated: the manifest at revision {0} holds chunk (id={1}, epoch={2}) at position {3}",
            p.rev, p.chunks[i].id, p.chunks[i].epoch, i);
        i = i + 1;
      }
    }
  }
}

/* A reader delivers offsets in order without gaps, all from one timeline. It
   may fail instead. */
spec ReaderConsistency observes eDeliver {
  var expected: int;
  var onOld: bool;
  var onNew: bool;

  start state Watching {
    entry {
      onOld = true;
      onNew = true;
    }
    on eDeliver do (c: Chunk) {
      assert c.id == expected,
        format("ReaderConsistency violated: the reader delivered offset {0} after offset {1}, skipping data",
          c.id, expected - 1);
      expected = expected + 1;
      onOld = onOld && OnTimeline(OldTimeline(), c);
      onNew = onNew && OnTimeline(NewTimeline(), c);
      assert onOld || onNew,
        format("ReaderConsistency violated: the reader mixed timelines at chunk (id={0}, epoch={1})",
          c.id, c.epoch);
    }
  }
}

/* A chunk of the new timeline, which is committed, is never trimmed from a
   local log while it is held by fewer than two members and the committed
   manifest does not hold it. */
spec QuorumOrTiered observes eCopy, eTrim, eCommitted {
  var copies: map[Chunk, int];
  var tiered: set[Chunk];

  start state Watching {
    on eCopy do (c: Chunk) {
      if (c in copies) {
        copies[c] = copies[c] + 1;
      } else {
        copies[c] = 1;
      }
    }
    on eCommitted do (p: (rev: int, m: Manifest, uids: set[int], chunks: seq[Chunk])) {
      var c: Chunk;
      tiered = default(set[Chunk]);
      foreach (c in p.chunks) {
        tiered += (c);
      }
    }
    on eTrim do (p: (member: int, chunk: Chunk)) {
      copies[p.chunk] = copies[p.chunk] - 1;
      if (OnTimeline(NewTimeline(), p.chunk) && !(p.chunk in tiered)) {
        assert copies[p.chunk] >= 2,
          format("QuorumOrTiered violated: member {0} trimmed committed chunk (id={1}, epoch={2}), which is left on {3} member(s) and not in the remote tier",
            p.member, p.chunk.id, p.chunk.epoch, copies[p.chunk]);
      }
    }
  }
}

/* Reachability witnesses. Each fails when its event happens, which shows a
   run that must hold is not vacuous. */
spec Witness404 observes eReader404 {
  start state Watching {
    on eReader404 do { assert false, "Witness: the reader hit a 404"; }
  }
}

spec WitnessReaderFailed observes eReaderFailed {
  start state Watching {
    on eReaderFailed do { assert false, "Witness: the reader failed"; }
  }
}

/* A reader hits a 404, passes the check, and delivers the new timeline's last
   chunk, so the check does not fail every reader that meets a truncation. */
spec WitnessRecovered404 observes eReader404, eDeliver {
  var seen404: bool;
  start state Watching {
    on eReader404 do { seen404 = true; }
    on eDeliver do (c: Chunk) {
      if (seen404 && c.id == 7 && c.epoch == 2) {
        assert false, "Witness: the reader recovered from a 404 and read the new timeline to its end";
      }
    }
  }
}

/* A reader refreshes at the end of its manifest and continues on the grown
   manifest, so the check at that refresh does not fail every reader. */
spec WitnessExtended observes eReaderExtended {
  start state Watching {
    on eReaderExtended do { assert false, "Witness: the reader continued on a refreshed manifest"; }
  }
}

/* A replica trims a chunk of the new timeline, so the epoch check does not
   stop retention for good. */
spec WitnessReplicaTrim observes eTrim {
  start state Watching {
    on eTrim do (p: (member: int, chunk: Chunk)) {
      if (p.member != 0 && p.chunk.epoch == 2) {
        assert false, format("Witness: replica {0} trimmed chunk (id={1}, epoch=2)", p.member, p.chunk.id);
      }
    }
  }
}
