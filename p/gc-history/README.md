# GC with a manifest history

Models orphan GC of group objects once the plugin keeps old manifest roots for a grace period (time travel, issue #394). The other GC models assume one current root. Here every root committed within the grace period is kept, and a group stays in use while any kept root references it.

The model is one stream on the writer's node. The freshness guards for a lagging manifest cache are proven in [`../gc-decision`](../gc-decision), so here the current root is read atomically. Fragments are left out: retention deletes them when it drops them, as without a history, so only group objects are kept for the grace period.

## The rule

The current root carries `history_first`: the lowest offset of the first entry of any root that was kept when it was committed, itself included. GC deletes a group only when its offset is below the current root's `history_first`, and it reads the current root again before each delete.

A group key holds only the group's first offset, and every group in a tree starts at or after its root's first entry. So a group below the lowest first entry of the kept roots is in no kept root's tree, at any depth, and there is no exception for a leading group or a leading kilo-group.

The writer computes `history_first` because only the writer can. It deletes old roots itself, so it knows which are kept, and it follows the parent refs, so it can tell committed roots from roots a deposed writer uploaded and never committed. It raises `history_first` only at a commit after the roots involved have been deleted, so a stale value is lower, never higher.

## Why each part is needed

| Part | If removed | Gate |
| --- | --- | --- |
| First-entry offsets, not `first_offset` with the leading-group exception | a rebalance factors the oldest root's groups into a kilo-group that starts below the oldest root's floor; once retention drops it from the current root, it is neither root's leading group, and GC deletes it while a root in between references it | `tcRebalanceFloor` |
| The current root's own first entry | after a reset, groups at the new, lower offsets are below the oldest root's first entry, including the current root's | `tcResetOldestOnly` |
| Resets | while roots from before a reset are kept, the current root's first entry has moved past groups that kept roots after the reset still reference; the bound must include the reset root's first entry, which is lower than every root after it | `tcResetNoRecord` |
| A fresh read of the current root | a reset that commits during the sweep lowers the bound after the snapshot | `tcResetSnapshotHead` |
| Computed by the writer, not by GC from the oldest root in the bucket | a deposed writer's root, built on the same parent with more retention applied, is the oldest root in the bucket once the parent expires; its first entry is above a kept root's | `tcUncommittedTwoRoots` |

Groups from before a reset are reclaimed once the roots from before it have expired, a commit has raised `history_first`, and the new timeline's first entry has passed their offsets.

## What the model captures

- `Store`: S3 group objects, the kept roots in commit order and every root object in the bucket in upload order. A commit fills in the root's `historyFirst` from the kept roots, as the writer does
- `Writer`: PUTs a step's new groups and then commits its root, the order a rebalance uses
- `Reaper`: expires the oldest kept root, standing for the grace period passing for it. It deletes no groups
- `GC`: snapshot, LIST and classify, then delete with the check repeated. `rule` selects the bound and `fresh` the re-read of the current root. The rules other than `WRITER_BOUND` also read the oldest root in the bucket
- `HistoryKept`: GC never deletes a group the current root references (`Live violated`), or one any kept root references (`History violated`)

The model of groups does not cover deleting old roots: which roots the reaper may delete, and GC no longer deleting roots from an older epoch while they are kept. The model below covers the roots left when the history is turned off.

## Turning the history off

When the grace period is set back to 0, a commit of a manifest that still has a history records itself as the oldest kept root and deletes the root before it. That delete is handed off and can fail. The root reaper deletes the roots below the oldest kept root that the current root records, and the writer then drops the history. Once there is no history, nothing deletes a root left below the current one: the reaper no longer runs, and GC deletes roots only from older epochs.

The writer drops the history only when the run started with no grace period, the current root recorded itself as the oldest kept root, and no commit has landed since the run started. A commit during the run may have kept the run's head, because the grace period was set above 0 and back, or failed to delete it, and the next run deletes it.

- `Stream` (`PSrc/Drain.p`): roots by revision, the oldest kept root the current root records, the live history, and a reaper run split into its start and its result so that commits and changes to the grace period land in between. `rule` selects when a result drops the history
- `DrainClean`: once the current root has no history, it is the only root (`Leaked`), and every committed root from the recorded oldest kept root up to the current root is kept (`Kept violated`)

| Part | If removed | Gate |
| --- | --- | --- |
| No commit since the run started, not the same live history | the grace period is set above 0 and back during a run; a commit in between keeps the run's head and leaves the live history unchanged, so the history is dropped with the old head left | `tcDrainSameLive` |
| Not also when a commit recorded itself as the oldest kept root | that commit's delete of the run's head failed | `tcDrainPersistedOldest` |

## Tests

| Test case | Expectation |
| --- | --- |
| `tcRebalanceWriterBound` | holds: the kilo-group is kept while a root references it; the orphan is reclaimed at once and the dropped groups once their roots expire (anti-vacuity) |
| `tcRebalanceExplore` | holds: the rebalance history with commits and expiries interleaved into a sweep |
| `tcResetWriterBound` | holds: after a reset, with roots from before it kept, every kept root's groups are kept and the orphan is reclaimed (anti-vacuity) |
| `tcResetFreshHead` | holds: a reset during the sweep |
| `tcResetExplore` | holds: the reset history with commits, expiries and sweeps interleaved; every group from before the reset is reclaimed in the end (anti-vacuity) |
| `tcUncommittedWriterBound` | holds: an uncommitted root is the oldest in the bucket; the groups are reclaimed once their roots expire (anti-vacuity) |
| `tcDrainNoCommit` | holds: commits whose delete may fail, reaper runs and changes to the grace period interleaved; in the end the history is dropped and the current root is the only root (anti-vacuity) |
| `tcDrainSameLiveFixedGrace` | holds: comparing the live history is enough while the grace period stays at 0 |
| `tcRebalanceFloor` | fails: `History violated: deleted group (800, 9) of kept root 2` |
| `tcResetOldestOnly` | fails: deletes a group after the reset |
| `tcResetNoRecord` | fails: `History violated: deleted group (300, 5) of kept root 4` |
| `tcResetSnapshotHead` | fails: deletes a group after the reset |
| `tcUncommittedTwoRoots` | fails: `History violated: deleted group (800, 1) of kept root 2` |
| `tcDrainSameLive` | fails: `Leaked: root 3 is below the head 5, which has no history` |
| `tcDrainPersistedOldest` | fails: `Leaked: root 3 is below the head 5, which has no history` |

```bash
p compile
p check -tc tcResetExplore        -i 8000 --sch-pct 20   # 0 bugs
p check -tc tcRebalanceFloor      -i 2000   # 1 bug: (800, 9)
p check -tc tcResetNoRecord       -i 2000   # 1 bug: (300, 5)
p check -tc tcUncommittedTwoRoots -i 2000   # 1 bug: (800, 1)
p check -tc tcDrainNoCommit       -i 5000   # 0 bugs
p check -tc tcDrainSameLive       -i 5000   # 1 bug: Leaked
```
