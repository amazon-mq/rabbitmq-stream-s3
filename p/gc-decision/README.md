# Integrated GC reap-decision

A model of the whole `rabbitmq_stream_s3_gc` decision in one state space. The other GC models each prove a single guard in isolation and collapse the remaining axes into a constant: `gc-reset` proves `still_dangling` re-reads the live floor, `gc-reset-multinode` proves `build_lookup` gates on the cache epoch, `gc-leading-group` and `gc-reset-leading-group` prove the leading-group carve-out. This model composes all three classify reasons and all the guards together so they can interact, with two stores that lag independently and a sweep a reset can interleave into. The point is the interactions, not re-proving each guard.

## The decision, as the code runs it

The sweep is three phases, each reading a different store, mirrored from the module:

1. `build_lookup` reads the committed epoch with a quorum read (`db:get_consistent`) and reads the floor and the leading-group carve-out from the local `manifest_replica` cache (`get_manifest_and_epoch`). It proceeds only when the cache epoch equals the committed epoch, and snapshots the committed epoch together with the cached floor and carve-out.
2. `classify` flags an object against that snapshot: a data fragment below the snapshot floor, a group below the floor that is neither the referenced leading group nor in skip-groups mode, or a manifest below the committed epoch.
3. `still_dangling` re-validates each candidate immediately before deleting it. A stale-epoch candidate is deleted with no re-check because the epoch is monotonic. A below-floor candidate re-reads the committed epoch with a quorum read and then the live cache once (`get_manifest_and_epoch`). It is deleted only when that cache read is at the committed epoch, the offset is below its floor and the group is not its leading group.

The committed manifest truth is carried only by the authoritative referenced and unreferenced announcements, exactly as in `gc-reset-multinode`. The cache is the single materialized copy the sweep reads, and it may lag. A reap is a bug only when it deletes a currently referenced object.

## The four guards

Each gate turns one off and reproduces a live deletion, so the model proves it load-bearing in the composed decision rather than in isolation.

| Guard | Where | If removed | Gate |
| --- | --- | --- | --- |
| A epoch gate | `build_lookup`: skip unless cache epoch equals committed epoch | a node that has not applied a reset sweeps against a stale-high floor and the live re-read confirms it | `tcGcCrossNodeStaleUnguarded` |
| B live-floor re-read | `still_dangling`: compare to the live floor, not the snapshot floor | a reset that lowers the floor between snapshot and execute lets the stale-high snapshot reap a re-tiered live fragment | `tcGcNoReread` |
| C live carve-out | `still_dangling`: re-derive the leading group from the live manifest | a reset plus forward retention installs a new referenced leading group below the live floor that the stale snapshot carve-out deletes | `tcGcNoLeadingReread` |
| D freshness re-check | `still_dangling`: quorum-read the committed epoch, then keep the object unless the cache is at it | a reset that commits after the snapshot, on a node whose cache has not applied it, passes the already-sampled epoch gate, and the live re-read sees the same stale-high floor | `tcGcResetAfterSnapshotStale` |

## Why guard D takes one cache read

`build_lookup` samples the committed epoch once, at the start of the sweep, so guard A cannot see a reset that commits later. On a node whose cache has not applied the reset sync, the sweep snapshots epoch N with a matching cache and an honest floor, a reset to N+1 then commits and re-tiers a live fragment below the old floor, and the live re-read returns the same stale-high floor. Guard D re-reads the committed epoch at the point of deletion and fails closed when the cache is behind it.

The epoch, the floor and the carve-out must come from the same cache read, taken after the quorum read. If the floor comes from one cache read and the epoch from a later one, the reset's sync can land between them: the first read supplies the stale-high floor at epoch N, and the second reports epoch N+1, which matches the committed epoch, so the live re-tier is deleted. `tcGcSyncBetweenReadsSplit` reproduces this. The model's `recheck` setting selects the variant: `NO_RECHECK` (no guard D), `SPLIT_READS` (two cache reads) or `ONE_READ` (the code).

The dangerous path is the operator CLI full sweep (`run/1` to `build_lookup`), which pins no writer epoch and relies on the consistent read and the cache-epoch gate.

## Tests

| Test case | Expectation |
| --- | --- |
| `tcGcBasicReclaim` | holds: data and stale-manifest orphans reclaimed, live fragment and current manifest preserved |
| `tcGcCrossNodeStaleGuarded` | holds: guard A fails closed when the cache epoch lags |
| `tcGcCrossNodeSynced` | holds: caught-up cache reclaims the deep orphan and preserves the live re-tier |
| `tcGcResetRereadHolds` | holds: guard B preserves the re-tier and still reclaims a genuine orphan |
| `tcGcLeadingGroupHolds` | holds: guard C preserves the newly promoted leading group and reclaims a deep orphan group |
| `tcGcResetAfterSnapshotGuarded` | holds: guard D preserves the re-tier when the reset commits after the snapshot |
| `tcGcSyncBetweenReadsOneRead` | holds: with one cache read, the sync landing at any point during execute cannot pair a stale floor with the current epoch |
| `tcGcExploreGuarded` | holds under PCT over reset timing and sync delivery, guard D on |
| `tcGcCrossNodeStaleUnguarded` | fails: guard A off reaps the live re-tier |
| `tcGcNoReread` | fails: guard B off reaps the live re-tier |
| `tcGcNoLeadingReread` | fails: guard C off reaps the live leading group |
| `tcGcResetAfterSnapshotStale` | fails: guard D off, reset after snapshot reaps the live re-tier |
| `tcGcSyncBetweenReadsSplit` | fails: guard D with two cache reads; the sync between them reaps the live re-tier |
| `tcGcExploreNoRecheck` | fails: PCT with guard D off reaches the same deletion |

`NoDanglingReference` is the single monitor: it observes the authoritative committed manifest and asserts GC never deletes a currently referenced object, across data, manifest, and leading-group objects at once.

```bash
p compile
p check -tc tcGcBasicReclaim              -i 2000   # 0 bugs
p check -tc tcGcResetAfterSnapshotGuarded -i 2000   # 0 bugs
p check -tc tcGcSyncBetweenReadsOneRead   -i 6000 --sch-pct 20   # 0 bugs
p check -tc tcGcExploreGuarded            -i 6000 --sch-pct 20   # 0 bugs
p check -tc tcGcResetAfterSnapshotStale   -i 2000   # 1 bug
p check -tc tcGcSyncBetweenReadsSplit     -i 2000   # 1 bug
p check -tc tcGcNoReread                  -i 2000   # 1 bug
p check -tc tcGcNoLeadingReread           -i 2000   # 1 bug
p check -tc tcGcCrossNodeStaleUnguarded   -i 2000   # 1 bug
```

## What the model does not cover

The stale-epoch reap path deletes with no re-check, and its safety rests on epoch monotonicity, which is the subject of the `writer-fencing` model rather than this one. The model is one stream and one sweeping node, with the rest of the cluster represented by the committed-truth announcements and the lagging cache. The fail-closed-on-quorum-error path (a partitioned node that cannot reach a quorum) is covered by `gc-reset-multinode` and is not repeated here.
