/* Safety monitors. Each judges against the ghost history of the leader of the
   epoch that made the change, which the decision functions never see. */

/* Agreement: every manifest a reader commits holds only chunks on the timeline
   of its epoch's leader. A reader that keeps chunks from another timeline
   fails this at its next commit. The exception is a manifest kept whole when
   the leader's log starts right after it: nothing left shows its timeline, and
   it is off the timeline only after the loss of committed data. Its chunks are
   not judged at that commit or later ones. */
spec Agreement observes eLeaderHist, eCommitted {
  var hists: map[int, seq[Chunk]];
  var unproven: set[Chunk];

  start state Watching {
    on eLeaderHist do (p: (epoch: int, hist: seq[Chunk])) {
      hists[p.epoch] = p.hist;
    }
    on eCommitted do (p: (epoch: int, m: Manifest, reason: Reason,
                          removed: seq[Chunk], isReset: bool, lf: int)) {
      var c: Chunk;
      if (!(p.epoch in hists)) { return; }
      if (p.reason == RECONCILE && !p.isReset && p.m.n > p.m.f && p.m.n == p.lf) {
        foreach (c in p.m.chunks) {
          unproven += (c);
        }
      }
      foreach (c in p.m.chunks) {
        if (c in unproven) { continue; }
        assert OnTimeline(hists[p.epoch], c),
          format("Agreement violated: manifest committed in epoch {0} holds chunk (id={1}, epoch={2}), which is not on that leader's timeline",
            p.epoch, c.id, c.epoch);
      }
    }
  }
}

/* No extra loss: reconciliation removes a chunk only if it is not on the
   leader's timeline, or, for a reset, if it is below the leader's local log
   (the local-ahead case, where user retention already dropped it locally). */
spec NoExtraLoss observes eLeaderHist, eCommitted {
  var hists: map[int, seq[Chunk]];

  start state Watching {
    on eLeaderHist do (p: (epoch: int, hist: seq[Chunk])) {
      hists[p.epoch] = p.hist;
    }
    on eCommitted do (p: (epoch: int, m: Manifest, reason: Reason,
                          removed: seq[Chunk], isReset: bool, lf: int)) {
      var c: Chunk;
      if (p.reason != RECONCILE) { return; }
      if (!(p.epoch in hists)) { return; }
      foreach (c in p.removed) {
        if (OnTimeline(hists[p.epoch], c)) {
          assert p.isReset && c.id < p.lf,
            format("NoExtraLoss violated: reconciliation in epoch {0} removed chunk (id={1}, epoch={2}), which is on the leader's timeline and in its local log",
              p.epoch, c.id, c.epoch);
        }
      }
    }
  }
}

/* Local retention driven by the manifest trims a leader chunk only if the
   manifest holds that same chunk, or held it and remote retention removed it. */
spec LeaderTrimSafety observes eLeaderTrim {
  start state Watching {
    on eLeaderTrim do (p: (epoch: int, chunk: Chunk, m: Manifest)) {
      var ok: bool;
      ok = p.chunk.id < p.m.f;
      if (!ok && p.chunk.id < p.m.n) {
        ok = p.m.chunks[p.chunk.id - p.m.f] == p.chunk;
      }
      assert ok,
        format("LeaderTrimSafety violated: the epoch {0} leader trimmed chunk (id={1}, epoch={2}), which the manifest does not hold",
          p.epoch, p.chunk.id, p.chunk.epoch);
    }
  }
}

/* Reachability witness. The driver names TRUNCATE or RESET, and the monitor
   fails when a committed reconciliation of that kind removes at least one
   chunk from the manifest. A failing run is the proof that the configured
   faults can make the remote tier discard data that way. */
spec Witness observes eWitnessTarget, eCommitted {
  var target: Outcome;
  var armed: bool;

  start state Watching {
    on eWitnessTarget do (o: Outcome) {
      target = o;
      armed = true;
    }
    on eCommitted do (p: (epoch: int, m: Manifest, reason: Reason,
                          removed: seq[Chunk], isReset: bool, lf: int)) {
      var o: Outcome;
      if (!armed || p.reason != RECONCILE || sizeof(p.removed) == 0) { return; }
      o = TRUNCATE;
      if (p.isReset) { o = RESET; }
      assert o != target,
        format("Witness: reconciliation reached outcome {0} and removed {1} chunk(s)",
          OutcomeName(o), sizeof(p.removed));
    }
  }
}

/* Reachability witness for the boundary rule: fails when a committed
   reconciliation keeps a manifest whose next offset is where the leader's log
   starts, with the leader's first chunk in a later epoch than the manifest's
   last. A failing run shows the rule is exercised. */
spec BoundaryWitness observes eLeaderHist, eCommitted {
  var hists: map[int, seq[Chunk]];

  start state Watching {
    on eLeaderHist do (p: (epoch: int, hist: seq[Chunk])) {
      hists[p.epoch] = p.hist;
    }
    on eCommitted do (p: (epoch: int, m: Manifest, reason: Reason,
                          removed: seq[Chunk], isReset: bool, lf: int)) {
      var h: seq[Chunk];
      if (p.reason != RECONCILE || p.isReset || p.m.n == p.m.f || p.m.n != p.lf) { return; }
      if (!(p.epoch in hists)) { return; }
      h = hists[p.epoch];
      if (p.lf >= sizeof(h)) { return; }
      assert h[p.lf].epoch <= p.m.chunks[sizeof(p.m.chunks) - 1].epoch,
        format("Witness: reconciliation kept a manifest ending at {0}, where the leader's log starts in epoch {1}",
          p.m.n, h[p.lf].epoch);
    }
  }
}

/* Without faults, a new leader holds every committed chunk, so every
   reconciliation is a MATCH. */
spec OnlyMatch observes eOutcome {
  start state Watching {
    on eOutcome do (o: Outcome) {
      assert o == MATCH, format("OnlyMatch violated: reconciliation reached outcome {0} without faults", OutcomeName(o));
    }
  }
}
