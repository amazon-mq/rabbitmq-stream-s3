# Timeline reconciliation after a leader change

Models how the replica reader reconciles the committed manifest with a new leader's local log, and the faults that can make them diverge. In the design under test, the manifest follows the leader's timeline using the rules of `osiris_log:truncate_to/4`, with the manifest in the role of the replica's log: it is kept, truncated after the last common chunk, or reset to the leader's local floor when no chunk is common. The current code (`start_reading0/1` in `rabbitmq_stream_s3_replica_reader`) is modeled alongside it.

## What the model captures

- Three Osiris members. Each chunk holds one offset, so a log is a sequence of `{Id, Epoch}` chunks. Each member also keeps its full history from offset 0 as a ghost, including chunks local retention has trimmed. The monitors judge against the ghost; the decision functions only see the local log
- Writes, replication to connected replicas, and commits. A chunk is committed once a replica has acknowledged it in the current epoch, because `osiris_writer` resets the committed chunk ID on start
- Faults: a crash truncates a member to its synced prefix, and a member whose local log becomes empty restarts at offset 0, as `osiris_log:init/1` does for a writer whose only segment has no valid chunk. A wipe removes a member's data
- Elections follow `select_leader/2` in `rabbit_stream_coordinator`: the highest `{Epoch, LastChunkId}` among a quorum of two or three members, with an empty tail last. A replica that connects is truncated to its longest common prefix with the leader
- Local retention driven by the manifest trims the leader's log below the manifest's last chunk. User retention trims the leader's oldest chunk regardless
- The replica reader for each epoch starts as a separate step after the election, so local retention and the previous epoch's reader can act before it reconciles. It uploads only committed chunks and applies remote retention, each as a write fenced by revision and epoch. Any failed write, or a gap between the manifest and the local log, sends it back to reconciliation

Out of scope: fragments, groups and S3 objects (the manifest is a sequence of chunks), replica manifest caches, remote readers, and local retention on replicas.

### Machines (`PSrc/`)

- `Cluster`: the members, the coordinator's elections and the faults. Actions are chosen nondeterministically after an optional scripted prefix
- `ReplicaReader`: reconciliation, upload and remote retention for one epoch
- `Store`: the committed manifest as one compare-and-swap register

### Decisions (`PSrc/Common.p`)

- `OSIRIS`, the design. The result is `MATCH`, `TRUNCATE` to the last common chunk, or `RESET` to the leader's local floor. `truncate_to/4` either finds a common chunk or deletes the whole log, so there is no "cannot decide" result
- `PREV_EMPTY`, `start_reading0/1` before reconciliation: open at `next_offset` with `empty` as the previous epoch and chunk, reset when `next_offset` is outside the local range, and retry when the local log is empty

### Monitors (`PSpec/`)

- `Agreement`: every manifest a reader commits holds only chunks on the timeline of its epoch's leader. A manifest kept whole because the leader's log starts at its next offset is not judged: nothing left shows its timeline, and it is off the timeline only after the loss of committed data
- `BoundaryWitness`: fails when a reconciliation keeps a manifest ending where the leader's log starts in a later epoch, to show that rule is exercised
- `NoExtraLoss`: reconciliation removes a chunk only if it is not on the leader's timeline, or, for a reset, if it is below the leader's local log
- `LeaderTrimSafety`: manifest-driven local retention trims a leader chunk only if the manifest holds that chunk, or held it before remote retention removed it
- `OnlyMatch`: without faults, every reconciliation is a `MATCH`
- `Witness`: fails when a committed reconciliation of the kind a driver names removes at least one chunk. A failing run proves that the configured faults can make the remote tier discard data that way

## Findings

- `truncate_to/4` needs the leader's local log to hold the manifest's last chunk. When `next_offset` falls on a segment boundary, `eval_local_retention/4` in `rabbitmq_stream_s3_hooks` keeps the segment that starts at `next_offset` and deletes the one before it, so the leader's log starts at `next_offset`. `truncate_to/4` then resets, through its gap rule or, after an epoch change, by running out of entries, without any fault (found by `tcNoFaultsOnlyMatch`). Local retention must keep the segment that holds `next_offset - 1`, which costs one extra segment only in that case. With that rule, the rules of `truncate_to/4` apply unchanged
- A reader that decides `MATCH` must still write the manifest with its epoch. Otherwise a deposed reader's in-flight commit can land after reconciliation, and the new leader's local retention then trims its own chunks against chunks from the old timeline (`tcNoFence`). The current replica reader does not write the manifest at start
- The current code reproduces both problems in the bug report: it keeps chunks from another timeline when the new leader has written past `next_offset` (`tcPrevEmpty`), and its reset discards chunks that are on the new leader's timeline when the leader lost the manifest's tail (`tcPrevEmptyOverDelete`)
- Local retention on a new leader must wait for reconciliation (`tcNoRetentionGate`)
- Uploading uncommitted chunks lets the manifest diverge from the next leader without any fault (`tcUploadUncommitted`)
- With uploads limited to committed chunks, `TRUNCATE` and `RESET` are both reachable from crashes that lose unsynced chunks on a majority, and from wiped members

## Tests

| Test case | Expectation |
| --- | --- |
| `tcDesign` | holds: the design with crashes, wipes and user retention, without a script |
| `tcDesignCrashTail` | holds: a committed tail lost on a majority, which truncates the manifest |
| `tcDesignWipeTail` | holds: wiped members and a replica with part of the tail, which truncates the manifest |
| `tcDesignBelowFloor` | holds: a last common chunk below the manifest's first offset, which resets the manifest |
| `tcNoFaultsOnlyMatch` | holds: no faults, every reconciliation is a `MATCH` |
| `tcRetentionGate` | holds: the scripted wipe followed by local retention, with the gate |
| `tcFence` | holds: the scripted stale commit, with the fencing write |
| `tcBoundaryMatch` | holds: no faults, and user retention trims the new leader's log to the manifest's next offset |
| `tcUploadUncommitted` | fails: `OnlyMatch violated` (TRUNCATE or RESET, depending on the schedule) |
| `tcPrevEmpty` | fails: `Agreement violated` |
| `tcPrevEmptyOverDelete` | fails: `NoExtraLoss violated` |
| `tcNoRetentionGate` | fails: `LeaderTrimSafety violated` |
| `tcNoFence` | fails under PCT: `LeaderTrimSafety violated` |
| `tcReachTruncateCrash` | fails: `Witness: reconciliation reached outcome TRUNCATE and removed ...` |
| `tcReachResetCrash` | fails: `Witness: reconciliation reached outcome RESET and removed ...` |
| `tcReachTruncateWipe` | fails: `Witness: reconciliation reached outcome TRUNCATE and removed ...` |
| `tcReachResetWipe` | fails: `Witness: reconciliation reached outcome RESET and removed ...` |
| `tcReachResetBelowFloor` | fails: `Witness: reconciliation reached outcome RESET and removed ...` |
| `tcReachBoundaryMatch` | fails: `Witness: reconciliation kept a manifest ending at ...` |

Without a script, `tcDesign` reaches a truncation only about once in 17,000 schedules, so it mostly checks matches and resets. The `tcDesign*` runs with a script cover truncation and the reset below the first offset. Each shares its driver with a reachability witness, which shows that the outcome is reached under that script.

`tcNoFence` needs a deposed reader's write to be delayed across several cluster steps, which the random strategy rarely produces. Use PCT. Some expected failures take thousands of schedules, so CI gives them a budget of 50000:

```bash
p compile
p check -tc tcDesign -i 5000
p check -tc tcDesignCrashTail -i 5000 --sch-pct 10
p check -tc tcNoFence -i 50000 --sch-pct 10   # 1 bug: LeaderTrimSafety
```
