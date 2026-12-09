/* Shared types, events and the reconciliation decision functions.

   Each chunk holds one offset, so a chunk ID is an offset and a log is a
   sequence of chunks indexed by ID. A member's full history from offset 0 is
   kept as a ghost (`hist`) that includes chunks local retention has trimmed.
   The ghost is the oracle for "on the leader's timeline": the decision
   functions only see the local log, `hist[lf..]`. */

type Chunk = (id: int, epoch: int);

/* The committed manifest: chunks `[f, n)`, where `chunks[i].id == f + i`. */
type Manifest = (f: int, n: int, chunks: seq[Chunk]);

enum Decision {
  /* The proposed design: `osiris_log:truncate_to/4` with the manifest in the
     role of the replica's log. */
  OSIRIS,
  /* Current `start_reading0/1`: open the data reader at `n` with `empty` as
     the previous epoch and chunk, reset when `n` is out of the local range,
     and retry when the local log is empty. */
  PREV_EMPTY
}

enum Outcome { MATCH, TRUNCATE, RESET, RETRY }

fun OutcomeName(o: Outcome): string {
  if (o == MATCH) { return "MATCH"; }
  if (o == TRUNCATE) { return "TRUNCATE"; }
  if (o == RESET) { return "RESET"; }
  return "RETRY";
}

/* For TRUNCATE, `cut` is the last chunk ID kept. For RESET, `cut` is the new
   floor (the leader's local first offset). */
type Verdict = (outcome: Outcome, cut: int);

enum Reason { APPEND, RETENTION, RECONCILE }

/* A scripted cluster action: `a` is the action number in `Cluster.DoAction`
   and `i` the member it applies to, or -1 for a nondeterministic choice. */
type Step = (a: int, i: int);

type Config = (
  decision: Decision,
  crashes: bool,
  wipes: bool,
  userRetention: bool,
  uploadUncommitted: bool,
  retentionGate: bool,
  fenceOnReconcile: bool,
  steps: int,
  readerSteps: int,
  script: seq[Step]
);

/* Cluster <-> replica reader. */
event eGetLeaderLog: (from: machine, epoch: int);
event eLeaderLog: (ok: bool, hist: seq[Chunk], lf: int);
event eGetCommitted: (from: machine, epoch: int, from_n: int);
event eCommittedChunks: (ok: bool, gap: bool, chunks: seq[Chunk]);
event eReconciled: int;

/* Store: the committed manifest pointer (Khepri) and its root (S3) as one
   compare-and-swap register, fenced by revision and epoch. */
event eStoreRead: machine;
event eStoreState: (rev: int, epoch: int, m: Manifest);
event eStoreCas: (from: machine, rev: int, epoch: int, m: Manifest,
                  reason: Reason, removed: seq[Chunk], isReset: bool, lf: int);
event eCasResult: bool;

event eStep;

/* Spec events. */
event eLeaderHist: (epoch: int, hist: seq[Chunk]);
event eCommitted: (epoch: int, m: Manifest, reason: Reason,
                   removed: seq[Chunk], isReset: bool, lf: int);
event eOutcome: Outcome;
event eLeaderTrim: (epoch: int, chunk: Chunk, m: Manifest);
event eWitnessTarget: Outcome;

/* The last chunk ID of each epoch in the local log `hist[lf..]`, newest epoch
   first. This is `osiris_log:last_epoch_chunk_ids/2`. Epochs never decrease
   along a log, so a backwards scan meets each epoch's last chunk first. */
fun LastEpochChunkIds(hist: seq[Chunk], lf: int): seq[Chunk] {
  var out: seq[Chunk];
  var i: int;
  var cur: int;
  i = sizeof(hist) - 1;
  cur = -1;
  while (i >= lf) {
    if (hist[i].epoch != cur) {
      out += (sizeof(out), hist[i]);
      cur = hist[i].epoch;
    }
    i = i - 1;
  }
  return out;
}

fun DecideOsiris(hist: seq[Chunk], lf: int, m: Manifest): Verdict {
  var next: int;
  var eos: seq[Chunk];
  var eo: Chunk;
  var i: int;

  next = sizeof(hist);
  if (m.n == m.f) {
    /* Nothing to compare: only the position matters. */
    if (m.n >= lf && m.n <= next) {
      return (outcome = MATCH, cut = -1);
    }
    return (outcome = RESET, cut = lf);
  }

  /* The leader's log starts right after the manifest, in the epoch of the
     manifest's last chunk or a later one. The leader no longer holds the chunk
     that would show the overlap, but without the loss of committed data the
     manifest is on its timeline, and resetting would discard that history. */
  if (m.n == lf && lf < next && hist[lf].epoch >= m.chunks[sizeof(m.chunks) - 1].epoch) {
    return (outcome = MATCH, cut = -1);
  }

  eos = LastEpochChunkIds(hist, lf);
  i = 0;
  while (i < sizeof(eos)) {
    eo = eos[i];
    if (eo.id >= m.f && eo.id < m.n) {
      if (m.chunks[eo.id - m.f].epoch == eo.epoch) {
        if (eo.id == m.n - 1) {
          return (outcome = MATCH, cut = -1);
        }
        return (outcome = TRUNCATE, cut = eo.id);
      }
    } else if (eo.id < m.f) {
      /* The leader's epoch ends below the manifest, and every older epoch
         ends lower still, so no manifest chunk is common. */
      return (outcome = RESET, cut = lf);
    } else {
      /* The leader's epoch extends past the manifest. If the manifest ends in
         the same epoch it is a prefix of the leader's log, unless the local
         log no longer holds the manifest's last chunk (the gap rule of
         `truncate_to/4`). Local retention keeps chunk `n - 1`, so this only
         happens when user retention has trimmed it. */
      if (m.chunks[sizeof(m.chunks) - 1].epoch == eo.epoch) {
        if (m.n - 1 < lf) {
          return (outcome = RESET, cut = lf);
        }
        return (outcome = MATCH, cut = -1);
      }
    }
    i = i + 1;
  }
  /* Exhausted: Osiris deletes the whole log. */
  return (outcome = RESET, cut = lf);
}

fun DecidePrevEmpty(hist: seq[Chunk], lf: int, m: Manifest): Verdict {
  var next: int;
  next = sizeof(hist);
  if (lf == next) {
    if (m.n == 0) {
      return (outcome = MATCH, cut = -1);
    }
    return (outcome = RETRY, cut = -1);
  }
  if (m.n < lf) {
    return (outcome = RESET, cut = lf);
  }
  if (m.n > next) {
    return (outcome = RESET, cut = lf);
  }
  return (outcome = MATCH, cut = -1);
}

fun Decide(d: Decision, hist: seq[Chunk], lf: int, m: Manifest): Verdict {
  if (d == OSIRIS) {
    return DecideOsiris(hist, lf, m);
  }
  return DecidePrevEmpty(hist, lf, m);
}

fun Slice(s: seq[Chunk], lo: int, hi: int): seq[Chunk] {
  var out: seq[Chunk];
  var i: int;
  i = lo;
  while (i < hi) {
    out += (sizeof(out), s[i]);
    i = i + 1;
  }
  return out;
}

fun OnTimeline(hist: seq[Chunk], c: Chunk): bool {
  return c.id < sizeof(hist) && hist[c.id] == c;
}
