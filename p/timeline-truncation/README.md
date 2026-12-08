# Truncating the remote tier after a leader change

Models how a truncation of the manifest is carried out once reconciliation has decided on it, and what the rest of the system does while it happens: replica caches that lag, local retention on every member, and a remote reader on another node. Which decision is correct, and which faults lead to it, is covered by [`timeline-reconciliation`](../timeline-reconciliation/README.md). This model starts from one fixed divergence.

## Scenario

Each chunk holds one offset.

- The old timeline is chunks 0..5 in epoch 1. The new leader L shares chunks 0..2 with it, then has chunks 3..7 in epoch 2, committed on L and on replica R1
- Replica R2 has not yet connected to L and still holds the old chunks 0..4. It connects at a nondeterministic point, is truncated to chunk 2, and receives chunks 3..7
- The committed manifest, from epoch 1, is group G1 = [F0 (0..1), F1 (2..3)] followed by fragment F2 (4..5). Every node's cache holds it with epoch 1

The new leader's replica reader truncates after chunk 2: it writes the prefix of F1 (chunk 2) under a new UID and a new group holding F0 and that prefix, commits the root, syncs every cache, and deletes G1, F1 and F2. It then uploads chunks 3..7 as F3 and commits again.

Concurrently:

- Each member runs manifest-driven local retention against its node's cache: trim below the manifest's last chunk, keeping the last local chunk
- A remote reader on R2's node reads from offset 0 using R2's cache and fetches groups and fragments. At the end of the manifest it refreshes the manifest from the cache, as the real reader does when its iterator is exhausted, and continues if the manifest has grown; otherwise it hands off to R2's local log

Out of scope: how the divergence arose and the choice of the cut (see `timeline-reconciliation`), GC, remote retention, and the S3 copy used to build the prefix.

### Machines (`PSrc/`)

- `Store`: the committed root and the objects by UID
- `Cache`: a node's manifest cache, storing the manifest with the epoch of the writer that produced it, and ignoring a sync older than the one it holds
- `Writer`: the new leader's replica reader carrying out the truncation and the upload
- `Members`: the three local logs, local retention, and R2's connection
- `Reader`: the remote reader and its handoff to the local log

### Guards

- The truncation deletes removed objects after the commit
- A fragment that spans the cut is replaced by its prefix, and its group by a new group
- Manifest-driven local retention trims only on a cached manifest written in the member's own epoch, on the leader and on replicas
- Whenever the reader refreshes its manifest from the cache, on a 404 and at the end of the manifest, it checks the last chunk it delivered against the refreshed manifest's epoch history, fails if it is not on that timeline, and otherwise continues at its position. On a 404, the code before reconciliation instead skipped every fragment that starts at or below the missing one
- Before handing off to the local log, the reader checks the last chunk it delivered against that log

### Monitors (`PSpec/`)

- `NoDanglingReference`: no object that the committed root reaches is deleted
- `Agreement`: every manifest the new leader commits covers `[f, n)` with exactly the chunks of the new timeline
- `ReaderConsistency`: a reader delivers offsets in order without gaps, all from one timeline, or fails
- `QuorumOrTiered`: a committed chunk of the new timeline is never trimmed while fewer than two members hold it and the remote tier does not
- Witnesses: a reader hits a 404, a reader fails, a reader recovers from a 404 and reads the new timeline to its end, a reader continues on a manifest refreshed at the end of the old one, and a replica trims a chunk of the new timeline

## Findings

- Replica retention needs the epoch check as much as the leader does. Once a replica has connected to the new leader, it holds chunks of the new timeline at offsets where its cached manifest still describes the old timeline, and trims them by offset. Those chunks are committed but not yet uploaded, so the trim leaves them on a single member (`tcNoReplicaRetentionCheck`)
- The current 404 handling skips data: a reader that meets a deleted group or fragment continues at the next fragment of the refreshed manifest and never delivers the offsets in between (`tcSkipOn404`)
- The real reader refreshes its manifest from the cache in two places: on a 404, and when its iterator is exhausted. Each refresh can move a reader from the old manifest to the new one, so each needs the epoch comparison. At the end of the old manifest, a reader that read chunks 0..5 of epoch 1 refreshes, finds F3 covering offset 6, and delivers chunk 6 of epoch 2 (`tcNoEpochOnExhausted`)
- The epoch comparison on a 404 is needed on its own, not only as a backstop for the handoff check. A reader that read the old F1 (chunks 2..3) and then meets the deleted F2 continues on the refreshed manifest at offset 4, which is now in the new F3, and delivers chunk 4 of epoch 2 after chunk 3 of epoch 1 without reaching the handoff (`tcNoEpochOn404`)
- The current handoff to the local log mixes timelines: a reader that read the old manifest to its end continues on a local log that has since been truncated and extended by the new leader (`tcNoHandoffCheck`)

## Tests

| Test case | Expectation |
| --- | --- |
| `tcDesign` | holds |
| `tcDeleteFirst` | fails: `NoDanglingReference violated` |
| `tcNoRewrite` | fails: `Agreement violated` |
| `tcNoReplicaRetentionCheck` | fails: `QuorumOrTiered violated` on a replica |
| `tcSkipOn404` | fails: `ReaderConsistency violated: ... skipping data` |
| `tcNoEpochOn404` | fails under PCT: `ReaderConsistency violated: the reader mixed timelines` |
| `tcNoEpochOnExhausted` | fails under PCT: `ReaderConsistency violated: the reader mixed timelines` |
| `tcNoHandoffCheck` | fails: `ReaderConsistency violated: the reader mixed timelines` |
| `tcReach404` | fails: `Witness: the reader hit a 404` |
| `tcReachReaderFailed` | fails: `Witness: the reader failed` |
| `tcReachRecovered404` | fails: `Witness: the reader recovered from a 404 and read the new timeline to its end` |
| `tcReachExtended` | fails: `Witness: the reader continued on a refreshed manifest` |
| `tcReachReplicaTrim` | fails: `Witness: replica ... trimmed chunk` |

The witnesses run the same configuration as `tcDesign`, so they show that the run that must hold reaches each of those paths.

```bash
p compile
p check -tc tcDesign -i 5000
p check -tc tcDesign -i 5000 --sch-pct 10
p check -tc tcSkipOn404 -i 50000   # 1 bug: ReaderConsistency
```
