/* Shared types, events and the fixed scenario.

   Each chunk holds one offset, so a chunk ID is an offset. The scenario starts
   after a leader change that `timeline-reconciliation` covers:

   - The old timeline is chunks 0..5 in epoch 1
   - The new leader's timeline shares chunks 0..2, then has chunks 3..7 in
     epoch 2, committed on the leader and on replica R1
   - Replica R2 has not connected to the new leader and still holds the old
     chunks 0..4
   - The committed manifest, from epoch 1, is group G1 = [F0 (0..1),
     F1 (2..3)] followed by fragment F2 (4..5). The last common chunk is 2, so
     F1 spans the cut */

type Chunk = (id: int, epoch: int);

/* A manifest entry points to a fragment or a group object by UID. `offset`
   is the first offset it covers; it ends where the next entry starts. */
type Entry = (offset: int, uid: int, isGroup: bool);

/* A fragment holds chunks; a group holds fragment entries. */
type Obj = (isGroup: bool, chunks: seq[Chunk], children: seq[Entry]);

/* The manifest root. `epochs` is the epoch history: the last chunk of each
   epoch, as `(id = LastChunkId, epoch = Epoch)`, oldest first. */
type Manifest = (f: int, n: int, entries: seq[Entry], epochs: seq[Chunk]);

type Config = (
  /* Delete removed objects after the truncation commit, not before. */
  deleteAfterCommit: bool,
  /* Replace a fragment that spans the cut by its prefix. */
  rewriteSpanning: bool,
  /* Manifest-driven local retention trims only on a cached manifest written
     in the member's own epoch, on the leader and on the replicas. */
  leaderEpochCheck: bool,
  replicaEpochCheck: bool,
  /* On a 404, check the last delivered chunk against the refreshed manifest
     instead of skipping past the missing fragment. */
  readerCheckOn404: bool,
  /* Within that check, compare the last delivered chunk with the refreshed
     manifest's epoch history. Without it, the reader continues at its
     position on any refreshed manifest. */
  readerEpochOn404: bool,
  /* When the reader reaches the end of its manifest and refreshes it from the
     cache, compare the last delivered chunk with the refreshed manifest's
     epoch history. */
  readerEpochOnExhausted: bool,
  /* Before handing off to the local log, check the last delivered chunk
     against it. */
  readerCheckOnHandoff: bool,
  steps: int
);

/* Object UIDs. */
fun UidF0(): int { return 10; }
fun UidF1(): int { return 11; }
fun UidG1(): int { return 12; }
fun UidF2(): int { return 13; }
fun UidF1Prefix(): int { return 21; }
fun UidG1New(): int { return 22; }
fun UidF3(): int { return 23; }

fun Range(lo: int, hi: int, epoch: int): seq[Chunk] {
  var out: seq[Chunk];
  var i: int;
  i = lo;
  while (i < hi) {
    out += (sizeof(out), (id = i, epoch = epoch));
    i = i + 1;
  }
  return out;
}

fun Concat(a: seq[Chunk], b: seq[Chunk]): seq[Chunk] {
  var out: seq[Chunk];
  var c: Chunk;
  out = a;
  foreach (c in b) {
    out += (sizeof(out), c);
  }
  return out;
}

fun OldTimeline(): seq[Chunk] { return Range(0, 6, 1); }
fun NewTimeline(): seq[Chunk] { return Concat(Range(0, 3, 1), Range(3, 8, 2)); }

fun OnTimeline(t: seq[Chunk], c: Chunk): bool {
  return c.id < sizeof(t) && t[c.id] == c;
}

/* Whether chunk `c` is on the timeline that an epoch history describes. */
fun OnEpochList(epochs: seq[Chunk], c: Chunk): bool {
  var k: int;
  k = 0;
  while (k < sizeof(epochs)) {
    if (epochs[k].epoch == c.epoch) {
      if (c.id > epochs[k].id) { return false; }
      if (k > 0 && c.id <= epochs[k - 1].id) { return false; }
      return true;
    }
    k = k + 1;
  }
  return false;
}

/* The entry that covers `pos`: the last one whose offset is at or below it. */
fun Covering(entries: seq[Entry], pos: int): int {
  var i: int;
  var found: int;
  found = -1;
  i = 0;
  while (i < sizeof(entries)) {
    if (entries[i].offset <= pos) { found = i; }
    i = i + 1;
  }
  return found;
}

/* Store. */
event eGetRoot: machine;
event eRoot: (rev: int, m: Manifest);
event ePut: (from: machine, uid: int, obj: Obj);
event ePutAck;
event eCas: (from: machine, rev: int, m: Manifest);
event eCasResult: bool;
event eDelete: (from: machine, uid: int);
event eDeleteAck;
event eFetch: (from: machine, uid: int);
event eFetchResult: (found: bool, obj: Obj);

/* Manifest caches. A sync carries the store revision so a stale sync is
   ignored. */
event eSync: (epoch: int, rev: int, m: Manifest);
event eReadCache: machine;
event eCacheState: (epoch: int, rev: int, m: Manifest);

/* Members. */
event eGetLog: (from: machine, member: int);
event eLog: (hist: seq[Chunk], lf: int);
event eStep;

/* Spec events. */
event eCommitted: (rev: int, m: Manifest, uids: set[int], chunks: seq[Chunk]);
event eDeleted: int;
event eCopy: Chunk;
event eTrim: (member: int, chunk: Chunk);
event eDeliver: Chunk;
event eReaderFailed;
event eReader404;
event eReaderExtended;
event eWitnessTrim: int;
