# Invariants

This document states the invariants the plugin relies on, precisely enough to check a proposed change against them. It assumes the design is understood (see [architecture.md](./architecture.md), [manifest.md](./manifest.md), [upload-path.md](./upload-path.md), and [read-path.md](./read-path.md)) and states only the properties those mechanisms must preserve, in the language of offsets, intervals, and sets of objects. Each invariant is named; the tables below group them by subsystem and point to the design doc that explains the mechanism.

## Notation

Offsets are non-negative integers. A stream's committed log occupies the half-open interval `[0, T)`, where `T` is the committed tail.

A manifest `M` describes the remote tier:

- `f(M)` and `n(M)` are its `first_offset` and `next_offset`, with `0 ≤ f(M) ≤ n(M) ≤ T`.
- `Obj(M)` is the set of S3 objects `M` references: fragments (the leaves of the manifest tree) and groups (its interior nodes).
- A fragment `x` carries an offset interval `I(x) = [lo(x), hi(x))`, a byte size `size(x) ≥ 0`, and a timestamp span `[t₀(x), t₁(x)]`. A group's interval is the union of its descendants'.
- `Frag(M) ⊆ Obj(M)` is the set of fragments, and `Cov(M) = ⋃_{x ∈ Frag(M)} I(x)` is the covered offset set.

States evolve as `M₀, M₁, …` under five operations: append (upload), rebalance, retention, replication, and reset (local-log-ahead recovery, see [Recovery](#recovery)). Unsubscripted symbols denote the current state.

`f_local` denotes the first offset of the local log, the floor below which the local log has been trimmed. The local segments cover `[f_local, T)`.

## Durability

| Invariant | Statement | Where |
|---|---|---|
| Coverage | `Cov(M) = [f, n)` and the fragment intervals are pairwise disjoint: every offset in `[f, n)` belongs to exactly one fragment, so the interior has no gap. | [upload-path.md](./upload-path.md) (Durability boundary) |
| Durability | Every offset in `[f, n)` is durable in S3, and durability is promised for `[f, n)` **only**, not for the un-tiered tail `[n, T)`. Local segments are reclaimed by two independent drivers: the tiering fun (segments below the one that holds `n - 1`, made safe by Coverage and Durability, and only against a manifest cached in the member's own epoch) and the user's retention bound (`max-age`/`max-bytes`), which is authoritative over upload progress and may trim un-tiered segments at or above `n` once they pass the bound. When that lifts `f_local` above `n`, the un-uploaded range `[n, f_local)` is lost from both tiers; see Reset safety. | [upload-path.md](./upload-path.md) (Drain loop), [architecture.md](./architecture.md) (Durability versus the local retention bound) |
| Contiguous advance | `n` is non-decreasing except under a truncation. An append adds one fragment `x` with `lo(x) = n` and sets `n := hi(x)`. No operation advances `n` over an offset outside `Cov`. | [upload-path.md](./upload-path.md) (Drain loop) |

> **Non-guarantee.** The plugin does not guarantee that every acked offset reaches S3. Only `[f, n)` is durable. The un-uploaded tail past the user's retention bound is lost exactly as a non-tiered stream with the same policy would lose it: the bound is a stream-retention limit, not a local-disk limit, and local trimming wins over upload progress (see [architecture.md](./architecture.md), "Durability versus the local retention bound", and issues #206/#225/#227). A formal model must therefore scope durability to `[f, n)` and model the retention-trim-past-seam + reset; it must not assert that every appended offset is eventually durable.

## Retention

Retention and truncation are the only operations that remove data. Retention removes only a prefix, and truncation removes only a suffix (see Recovery).

| Invariant | Statement | Where |
|---|---|---|
| Prefix monotonicity | A step sends `f` to some `f′` with `f ≤ f′ ≤ n` and leaves `n` fixed; afterwards `Cov(M) = [f′, n)`. So `f` is non-decreasing and no offset `≥ f′` is removed. | [manifest.md](./manifest.md) (Retention within groups) |
| Deletion set | The objects deleted are exactly `{ x ∈ Obj(M) : I(x) ⊆ [f, f′) }`: the fragments wholly below `f′` and the groups all of whose descendants are. Every object with `hi > f′` survives. | [manifest.md](./manifest.md) (Retention within groups) |
| Idempotence | For fixed parameters a second evaluation deletes `∅`. Group objects are immutable, so a re-evaluation re-reads the same children; idempotence requires skipping the already-removed prefix below `f`. | [manifest.md](./manifest.md) (Retention within groups) |
| Accounting | `total_size(M) = Σ_{x ∈ Frag(M)} size(x)`, and `f(M) = min_{x ∈ Frag(M)} lo(x)` (or `n(M)` when `Frag(M) = ∅`). | [manifest.md](./manifest.md) (Retention within groups) |

## Manifest structure

| Invariant | Statement | Where |
|---|---|---|
| Ordering | Fragment intervals are pairwise disjoint and totally ordered by offset, so an offset resolves to at most one fragment; a group's children are stored in increasing offset order. | [manifest.md](./manifest.md) (Data structure) |
| Immutability | Group objects are immutable. `Obj(M)` changes only by creation (rebalance adds a group and removes nothing) and by deletion (Deletion set). No object's bytes are rewritten. | [manifest.md](./manifest.md) (Factoring out groups) |
| Edit ordering | Within the edit sequence a persist emits, the append that creates an entry precedes any rebalance edit that replaces it. | [manifest.md](./manifest.md) (Edit ordering when rebalancing) |
| Epoch history | The root's epoch history `E(M)` is strictly increasing in both epoch and chunk ID and every chunk ID in it is below `n`. When `M` holds chunks, its last chunk ID is in `[f, n)` and at or above the offset of the last root entry. An append extends `E` with the epochs of the new fragment's chunks, and no other edit changes it, so entries below `f` describe chunks retention removed. `apply_edit/2` checks these properties on every edit. | [manifest.md](./manifest.md) (Epoch history) |
| Single mutator | Persist, rebalance, and retention all rewrite the leading entries, and at most one is in flight, so none observes a front another has concurrently changed. | [upload-path.md](./upload-path.md) (Functional core) |

## Consistency and concurrency

| Invariant | Statement | Where |
|---|---|---|
| Local authority | The leader's local log is authoritative: when the replica reader starts, `M` is reconciled with the leader's timeline by the rules `osiris_log:truncate_to/4` applies to a replica's log, so that every chunk in `Cov(M)` is on the leader's timeline and `n(M) ≤ T_local`. Write availability is never blocked on the remote tier. | [manifest.md](./manifest.md) (Resolving the manifest) |
| Fencing | The reconciled manifest is committed in the reader's epoch before it is cached or synced to replicas, even when reconciliation changes nothing, so a deposed reader's commit cannot land after it (Epoch monotonicity). A stream that never committed a manifest is not fenced: its first persist conflicts with a deposed reader's first commit. | [manifest.md](./manifest.md) (Resolving the manifest) |
| Key disjointness | Every object key carries a random UID, so writers contending across a leader change produce disjoint subsets of `Obj` and cannot overwrite one another. | [manifest.md](./manifest.md) (Concurrency control) |
| Epoch monotonicity | The committed-manifest pointer in Khepri carries a non-decreasing epoch; an update tagged with epoch `e` is rejected once an update with epoch `> e` has committed, so a deposed writer cannot advance the committed manifest past its successor. | [manifest.md](./manifest.md) (Concurrency control) |

## Replication

| Invariant | Statement | Where |
|---|---|---|
| Replica prefix | A replica's applied edits are always a prefix `(ε₁, …, ε_j)` of the writer's edit sequence, and its manifest equals `fold(apply, M₀, (ε₁, …, ε_j))`. A sequence gap forces a re-sync rather than an out-of-order apply. Modeled in [`tla/manifest-replication/`](../tla/manifest-replication/). | [manifest.md](./manifest.md) (Manifest edit replication) |

## Recovery

Append, rebalance, and retention keep the remote tier a contiguous extension below the local log. None of them handles the local log being trimmed past the tier: when user retention deletes segments faster than they upload, the local floor `f_local` rises above the seam `n`, and the offsets `[n, f_local)` are durable in neither tier and can never be uploaded. The reset operation recovers from this. The local retention bound is authoritative and is never extended to wait for upload, so reset accepts the loss rather than stalling (see [architecture.md](./architecture.md), Durability versus the local retention bound).

| Invariant | Statement | Where |
|---|---|---|
| Truncation | After a truncation to chunk `c`, `Cov(M′) = [f, hi(c))` and every chunk in `Cov(M′)` is on the leader's timeline. The objects deleted are exactly those of `Obj(M)` at or above `f` that `M′` no longer references: the fragments and groups entirely after `c`, the fragment that holds `c` when `c` is not its last chunk, and every group that holds that fragment. Each replaced object is rewritten under a new UID, so no object's bytes change (Immutability), and the deletes happen after `M′` is committed. | [manifest.md](./manifest.md) (Resolving the manifest) |
| Timeline reset | When no chunk in `M` is on the leader's timeline, the writer discards `M`, installs the empty manifest at the leader's floor, `f := n := f_local`, and deletes every object of `M` after the commit. `f` may move down here, below objects of `M` that GC would never reach. | [manifest.md](./manifest.md) (Resolving the manifest) |
| Reset safety | When `f_local > n`, the writer discards `M` and installs the empty manifest at the floor: `f := n := f_local` and `Frag := ∅`. Coverage and Durability hold vacuously, since `Cov = ∅ = [f, n)`; the step advances `n` over `[n, f_local)` only while emptying coverage, so it never claims durability it lacks. This is the inverse of the #206 hole, which advanced `n` while claiming coverage. `f` and `n` are non-decreasing, and the seam is restored at `f_local`, so Tier overlap holds again with the remote tier empty and the local segments covering `[f_local, T)`. The discarded range `[f, f_local)` is lost by design: it is the un-uploaded tail together with the now-disconnected durable prefix, which cannot be kept without a hole in `M`. | [architecture.md](./architecture.md) (Durability versus the local retention bound) |

## Garbage collection

GC reaps an S3 object only when it can prove the object is not live. For an object whose stream is still in the committed lookup that proof is the monotonic offset/epoch barrier. For an object whose stream is absent from the lookup (deleted, never committed, or missing a local replica) the proof is the per-stream anchor.

| Invariant | Statement | Where |
|---|---|---|
| Anchor ordering | A stream's anchor is committed to Khepri before its first S3 object is written, so no object can exist under a prefix whose anchor is absent. The anchor's presence therefore witnesses a live stream, and its absence witnesses a prefix that is safe to reap. | [operations.md](./operations.md#safety-guarantee-the-anchor) |
| Anchor removal | The anchor is kept alive by a `keep_while` on the stream queue, so it is removed in the same transaction that deletes the queue. The "stream deleted" signal is permanent and cannot be lost to a crash. | [operations.md](./operations.md#safety-guarantee-the-anchor) |
| Anchor read | An object whose stream is absent from the lookup is reaped only when a strongly-consistent read reports its anchor absent; a present anchor or a non-quorum read fails closed. A stale local read could report a live stream's anchor absent, so the consistent read is load-bearing. Modeled in [PR #311](https://github.com/amazon-mq/rabbitmq-stream-s3/pull/311). | [operations.md](./operations.md#safety-guarantee-the-anchor) |

## Cached state

The invariants above are stated over the manifest `M`, but no reader consults `M` directly: every consumer reads a node-local cache of it (`rabbitmq_stream_s3_manifest_replica`'s ETS table). The cache is volatile state with its own lifecycle, and the read-path invariants only follow from the durable-state invariants if the cache's relationship to `M` is itself pinned down. `Cache(node, S)` denotes the cache row for stream `S` on a node, with two states: a resolved manifest (possibly empty) and `pending` (attached but not yet resolved or synced, or no row at all yet - a missing row defaults to pending, it is never a distinct third state).

| Invariant | Statement | Where |
|---|---|---|
| Cache availability | On any node hosting a member of `S`, `Cache(node, S)` is treated as pending from before the member finishes init, and therefore from before any reader can attach. The member-init hooks write the pending marker synchronously; reconciliation (writer node) or the writer's sync (replica nodes) replaces it. A missing row is not a positive statement of anything: tiering is unconditional and plugin-wide (no per-stream opt-out, so there is no "un-tiered stream" a missing row could mean), and it defaults to pending exactly like an explicit marker, precisely because the marker write can itself fail (the registration call to the per-node cache singleton can transiently error) and must not be trusted as an unconditional guarantee. | [read-path.md](./read-path.md) (Offset spec resolution) |
| Cache coherence | A resolved row is the writer's manifest at some point in time, and only moves forward: a replica's row is a prefix of the writer's edit history (Replica prefix), the writer's own row is written only by its reconciliation (after the fencing commit, see Fencing), persist, and reset paths, and `mark_pending` is insert-if-absent so a resolved row is never downgraded to pending. | [manifest.md](./manifest.md) (Manifest edit replication) |
| Miss semantics | `pending` means the remote tier's extent is unknown, and every consumer must fail in the direction that cannot lose data: the read path fails closed (a retryable error, never a local fallback that would skip `[f, f_local)`), local retention deletes nothing, GC treats the stream as unsweepable, counters are left uncorrected, and the writer's own resolution ignores the row and reads the store. A missing row is `pending`, not a separate state, so it carries the identical obligation. No consumer may branch on a catch-all over cache states. | [read-path.md](./read-path.md) (Offset spec resolution) |

## Read path

| Invariant | Statement | Where |
|---|---|---|
| Exactly-once | A read started at spec `s` delivers each offset of `[max(s, f), T)` exactly once, in strictly increasing order, across both tiers. A seek into a group resolves to the unique fragment containing the target (Ordering), not the group's first child. A fail-closed attach (Miss semantics) is not a violation: it delivers nothing and the consumer retries; only a delivery that skips an offset of `[max(s, f), T)` violates this invariant. | [read-path.md](./read-path.md) |
| Reader timeline consistency | The chunks a reader delivers are a prefix of a single timeline, or the reader fails. The remote reader checks its last delivered chunk against the refreshed manifest's epoch history after a 404 and at the end of its iterator, and the log reader checks it against the local log's epoch history before the handoff to the local tier. | [read-path.md](./read-path.md) (Timeline checks) |
| Tier overlap | The local segments cover `[f_local, T)` while the remote tier covers `[f, n)`, with `f_local ≤ n` in steady state, so the tiers overlap on `[f_local, n)`. The reader routes every offset at or above `f_local` to the local tier and the rest of `[f, n)` to the remote tier, handing off at the shared offset `f_local`, so no offset is skipped or repeated at the seam. | [read-path.md](./read-path.md) |
