%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(manifest_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3, [fragment_ref, manifest_ref, group_ref]).
-import_record(rabbitmq_stream_s3_history, [manifest_history]).
-import_record(rabbitmq_stream_s3_manifest, [root_meta, manifest, edit]).

%% Each test fragment covers 100 offsets and is 100 bytes of segment data.
-define(SZ, 100).

all() ->
    [
        partial_group_consumption_basic,
        partial_group_max_bytes_does_not_regress_first_offset,
        partial_group_max_age_no_negative_total_size,
        partial_then_full_consumption_removes_group,
        kilo_group_max_age_partial,
        kilo_group_max_bytes,
        kilo_group_full_consumption,
        mega_group_retention,
        multi_tier_idempotent,
        apply_edit_appends_in_order,
        apply_edit_truncates_from_front,
        apply_edit_rejects_stale_append,
        apply_edit_rejects_gap_append,
        apply_edit_rejects_unaligned_pos,
        apply_edit_rejects_out_of_bounds_replace,
        apply_edit_rejects_nonzero_pos_truncate,
        apply_edit_rejects_negative_total_size,
        root_round_trips_epochs,
        root_round_trips_empty,
        root_round_trips_meta_and_history,
        edit_carries_history,
        root_rejects_other_versions,
        append_epochs_continues_and_extends,
        append_epochs_rejects_regressions,
        apply_edit_sets_epochs_on_append,
        apply_edit_keeps_epochs_without_append,
        apply_edit_keeps_epochs_through_retention,
        apply_edit_keeps_epochs_when_emptied,
        well_formed_checks_epochs
    ].

init_per_suite(Config) -> Config.
end_per_suite(Config) -> Config.

%% ------------------------------------------------------------------
%% Tests
%% ------------------------------------------------------------------

%% A single partial consumption behaves as expected: the oldest two children
%% are removed, total_size and first_offset advance to the first survivor.
%% This pins the first-cycle behavior the idempotency fix must not change.
partial_group_consumption_basic(_Config) ->
    {Manifest0, GetGroup} = grouped_manifest(),
    {Refs, M1} = run_cycle(Manifest0, [{max_bytes, 250}], 5000, GetGroup),
    ?assertEqual([0, 100], fragment_offsets(Refs)),
    ?assertEqual(200, M1#manifest.total_size),
    ?assertEqual(200, M1#manifest.first_offset),
    %% The group entry stays in the root (partial consumption).
    ?assertEqual(?ENTRY_B, byte_size(M1#manifest.entries)).

%% Regression for the primary finding: a second retention cycle against a
%% partially-consumed group must not re-process the already-removed prefix.
%% The immutable group object still lists F1/F2, so without the fix the second
%% cycle re-removes F1 and regresses first_offset below the real data floor.
partial_group_max_bytes_does_not_regress_first_offset(_Config) ->
    {Manifest0, GetGroup} = grouped_manifest(),
    %% Cycle 1: remove F1, F2. first_offset -> 200 (F3), total_size -> 200.
    {_Refs1, M1} = run_cycle(Manifest0, [{max_bytes, 250}], 5000, GetGroup),
    ?assertEqual(200, M1#manifest.first_offset),
    %% Cycle 2: a tighter cap removes only F3; first_offset advances to 300.
    {Refs2, M2} = run_cycle(M1, [{max_bytes, 150}], 6000, GetGroup),
    ?assertEqual([200], fragment_offsets(Refs2)),
    ?assertEqual(300, M2#manifest.first_offset),
    ?assertEqual(100, M2#manifest.total_size),
    %% first_offset must never regress below the previous cycle's floor.
    ?assert(M2#manifest.first_offset >= M1#manifest.first_offset).

%% Regression: re-processing an already-removed prefix double-subtracts its
%% size and would drive total_size negative (which crashes the persist when it
%% is serialized as an unsigned field). After the fix the second cycle sizes
%% only the surviving children.
partial_group_max_age_no_negative_total_size(_Config) ->
    {Manifest0, GetGroup} = grouped_manifest(),
    %% Cycle 1: max_bytes removes F1, F2. total_size -> 200, first_offset -> 200.
    {_Refs1, M1} = run_cycle(Manifest0, [{max_bytes, 250}], 5000, GetGroup),
    ?assertEqual(200, M1#manifest.total_size),
    %% Cycle 2: max_age expires F1, F2, F3 (last_ts 1000/2000/3000) but not F4
    %% (4000). Cutoff = Now - MaxAge = 9000 - 5500 = 3500.
    {Refs2, M2} = run_cycle(M1, [{max_age, 5500}], 9000, GetGroup),
    %% Only F3 is newly removable; F1/F2 are already gone.
    ?assertEqual([200], fragment_offsets(Refs2)),
    ?assertEqual(100, M2#manifest.total_size),
    ?assert(M2#manifest.total_size >= 0).

%% A partial consumption followed by a cycle that consumes the rest must fully
%% remove the group (entry + object) and account only for the survivors, not
%% re-list the already-removed prefix.
partial_then_full_consumption_removes_group(_Config) ->
    {Manifest0, GetGroup} = grouped_manifest(),
    {_Refs1, M1} = run_cycle(Manifest0, [{max_bytes, 250}], 5000, GetGroup),
    %% Cycle 2: a tiny cap consumes the remaining survivors F3, F4 entirely.
    {Refs2, M2} = run_cycle(M1, [{max_bytes, 50}], 6000, GetGroup),
    %% The group entry is gone from the root and total_size reaches zero.
    ?assertEqual(<<>>, M2#manifest.entries),
    ?assertEqual(0, M2#manifest.total_size),
    %% Only the survivors and the group object are deleted; F1/F2 are not
    %% re-deleted.
    ?assertEqual([200, 300], fragment_offsets(Refs2)),
    ?assertEqual(1, length(group_refs(Refs2))).

%% A kilo-group (a group of groups) where max_age expires the first inner group
%% wholly and the second inner group partially. Retention must descend two
%% levels: delete the wholly-consumed inner group object plus the expired leaf
%% fragments, leave the kilo-group entry in place, and advance first_offset to
%% the oldest survivor.
kilo_group_max_age_partial(_Config) ->
    {M0, GetGroup} = kilo_manifest(),
    %% last_ts are 1000..4000 for the kilo's fragments, 5000 for the trailing
    %% root fragment. Cutoff = 9000 - 5500 = 3500 expires F0..F2, keeps F3, F4.
    {Refs, M1} = run_cycle(M0, [{max_age, 5500}], 9000, GetGroup),
    ?assertEqual([0, 100, 200], fragment_offsets(Refs)),
    %% Exactly the first inner group object is deleted (it is wholly consumed).
    ?assertEqual(1, length(group_refs(Refs))),
    ?assertEqual(300, M1#manifest.first_offset),
    ?assertEqual(2 * ?SZ, M1#manifest.total_size),
    %% The kilo-group entry survives, so the two root entries remain.
    ?assertEqual(2 * ?ENTRY_B, byte_size(M1#manifest.entries)).

%% max_bytes across a kilo-group: the size to remove is computed by descending
%% to leaves (group entries carry no size).
kilo_group_max_bytes(_Config) ->
    {M0, GetGroup} = kilo_manifest(),
    %% total_size = 500. max_bytes 250 removes the oldest 250 bytes: F0, F1, F2.
    {Refs, M1} = run_cycle(M0, [{max_bytes, 250}], 1000, GetGroup),
    ?assertEqual([0, 100, 200], fragment_offsets(Refs)),
    ?assertEqual(1, length(group_refs(Refs))),
    ?assertEqual(300, M1#manifest.first_offset),
    ?assertEqual(2 * ?SZ, M1#manifest.total_size).

%% Expiring everything consumes the whole kilo-group and the trailing root
%% fragment: both root entries are spliced and every nested object is deleted.
kilo_group_full_consumption(_Config) ->
    {M0, GetGroup} = kilo_manifest(),
    {Refs, M1} = run_cycle(M0, [{max_age, 0}], 99999999, GetGroup),
    ?assertEqual([0, 100, 200, 300, 400], fragment_offsets(Refs)),
    %% The kilo-group object and both inner group objects are deleted.
    ?assertEqual(3, length(group_refs(Refs))),
    ?assertEqual(<<>>, M1#manifest.entries),
    ?assertEqual(0, M1#manifest.total_size),
    ?assertEqual(M0#manifest.next_offset, M1#manifest.first_offset).

%% A three-level tree (mega-group of kilo-groups of groups) is handled to leaf
%% granularity.
mega_group_retention(_Config) ->
    {M0, GetGroup} = mega_manifest(),
    %% Remove just the oldest fragment by bytes (total 800, keep 700).
    {Refs, M1} = run_cycle(M0, [{max_bytes, 700}], 1000, GetGroup),
    ?assertEqual([0], fragment_offsets(Refs)),
    ?assertEqual(100, M1#manifest.first_offset),
    ?assertEqual(7 * ?SZ, M1#manifest.total_size).

%% Multi-tier retention is idempotent across cycles: a second pass against the
%% partially-consumed kilo-group does not re-delete the objects the first pass
%% removed and keeps total_size and first_offset consistent.
multi_tier_idempotent(_Config) ->
    {M0, GetGroup} = kilo_manifest(),
    {Refs1, M1} = run_cycle(M0, [{max_bytes, 350}], 1000, GetGroup),
    ?assertEqual([0, 100], fragment_offsets(Refs1)),
    ?assertEqual(200, M1#manifest.first_offset),
    ?assertEqual(300, M1#manifest.total_size),
    %% Second cycle removes only the next fragment; F0/F1 are not revisited.
    {Refs2, M2} = run_cycle(M1, [{max_bytes, 250}], 1000, GetGroup),
    ?assertEqual([200], fragment_offsets(Refs2)),
    ?assertEqual(300, M2#manifest.first_offset),
    ?assertEqual(200, M2#manifest.total_size),
    ?assert(M2#manifest.first_offset >= M1#manifest.first_offset).

%% ------------------------------------------------------------------
%% apply_edit/2 trust-boundary hardening
%% ------------------------------------------------------------------
%%
%% apply_edit/2 raises on a structurally inconsistent edit so the replica cache
%% can catch it and resync rather than silently corrupt its entries array or
%% crash the per-node cache shared by every stream.

apply_edit_appends_in_order(_Config) ->
    M0 = mk_manifest([0], 100),
    Edit = append_edit(1, 100, byte_size(M0#manifest.entries)),
    M1 = rabbitmq_stream_s3_manifest:apply_edit(Edit, M0),
    ?assertEqual(2 * ?ENTRY_B, byte_size(M1#manifest.entries)),
    ?assertEqual(200, M1#manifest.total_size),
    ?assertEqual(2, M1#manifest.next_offset).

apply_edit_truncates_from_front(_Config) ->
    M0 = mk_manifest([0, 1], 200),
    Edit = #edit{
        first_offset = 1,
        first_timestamp = 10,
        first_last_timestamp = 11,
        next_offset = undefined,
        size = -100,
        entries = <<>>,
        pos = 0,
        len = ?ENTRY_B
    },
    M1 = rabbitmq_stream_s3_manifest:apply_edit(Edit, M0),
    ?assertEqual(?ENTRY_B, byte_size(M1#manifest.entries)),
    ?assertEqual(100, M1#manifest.total_size).

%% The double-apply shape: an append whose Pos is short of the array end
%% because this replica already applied it. Must be rejected, not spliced in.
apply_edit_rejects_stale_append(_Config) ->
    M0 = mk_manifest([0, 1], 200),
    Stale = append_edit(2, 100, ?ENTRY_B),
    ?assertError(_, rabbitmq_stream_s3_manifest:apply_edit(Stale, M0)).

%% An append whose Pos is past the array end (this replica missed edits).
apply_edit_rejects_gap_append(_Config) ->
    M0 = mk_manifest([0], 100),
    Ahead = append_edit(1, 100, 3 * ?ENTRY_B),
    ?assertError(_, rabbitmq_stream_s3_manifest:apply_edit(Ahead, M0)).

apply_edit_rejects_unaligned_pos(_Config) ->
    M0 = mk_manifest([0], 100),
    Edit = (append_edit(1, 100, 0))#edit{pos = 1},
    ?assertError(_, rabbitmq_stream_s3_manifest:apply_edit(Edit, M0)).

apply_edit_rejects_out_of_bounds_replace(_Config) ->
    M0 = mk_manifest([0], 100),
    Edit = #edit{
        first_offset = 0,
        first_timestamp = 0,
        first_last_timestamp = 1,
        next_offset = undefined,
        size = 0,
        entries = frag_entry(9),
        pos = 0,
        len = 2 * ?ENTRY_B
    },
    ?assertError(_, rabbitmq_stream_s3_manifest:apply_edit(Edit, M0)).

apply_edit_rejects_nonzero_pos_truncate(_Config) ->
    M0 = mk_manifest([0, 1], 200),
    Edit = #edit{
        first_offset = 0,
        first_timestamp = 0,
        first_last_timestamp = 1,
        next_offset = undefined,
        size = -100,
        entries = <<>>,
        pos = ?ENTRY_B,
        len = ?ENTRY_B
    },
    ?assertError(_, rabbitmq_stream_s3_manifest:apply_edit(Edit, M0)).

apply_edit_rejects_negative_total_size(_Config) ->
    M0 = mk_manifest([0], 50),
    Edit = #edit{
        first_offset = 1,
        first_timestamp = 10,
        first_last_timestamp = 11,
        next_offset = undefined,
        size = -100,
        entries = <<>>,
        pos = 0,
        len = ?ENTRY_B
    },
    ?assertError(_, rabbitmq_stream_s3_manifest:apply_edit(Edit, M0)).

root_round_trips_epochs(_Config) ->
    M = (mk_manifest([0, 1, 2], 300))#manifest{epochs = [{1, 0}, {4, 1}, {9, 2}]},
    Bin = rabbitmq_stream_s3_manifest:serialize_root(M),
    ?assertEqual(M, rabbitmq_stream_s3_manifest:parse_root(Bin)).

root_round_trips_empty(_Config) ->
    M = #manifest{first_offset = 7, next_offset = 7},
    Bin = rabbitmq_stream_s3_manifest:serialize_root(M),
    ?assertEqual(M, rabbitmq_stream_s3_manifest:parse_root(Bin)).

%% A root records its own metadata and the history of the kept roots, and the
%% metadata can be read from a prefix of the object.
root_round_trips_meta_and_history(_Config) ->
    Ref = fun(R) -> #manifest_ref{revision = R, epoch = 2, uid = 16#a0 + R} end,
    History = #manifest_history{
        first = 300, oldest = Ref(4), oldest_first = 800, resets = [{300, Ref(9)}]
    },
    M = (mk_manifest([0, 1, 2], 300))#manifest{epochs = [{2, 2}], history = History},
    Meta = #root_meta{
        revision = 11, committed_at = 1_700_000, parent = Ref(10), reset = false, first_entry = 0
    },
    Bin = rabbitmq_stream_s3_manifest:serialize_root(M, Meta),
    ?assertEqual(M, rabbitmq_stream_s3_manifest:parse_root(Bin)),
    ?assertEqual({ok, Meta, History}, rabbitmq_stream_s3_manifest:parse_root_meta(Bin)),
    Prefix = binary:part(Bin, 0, ?MANIFEST_HEADER_SIZE + ?ROOT_META_SIZE + ?RESET_ENTRY_B),
    ?assertEqual({ok, Meta, History}, rabbitmq_stream_s3_manifest:parse_root_meta(Prefix)),
    ?assertEqual(
        incomplete, rabbitmq_stream_s3_manifest:parse_root_meta(binary:part(Prefix, 0, 100))
    ),
    %% A root with no parent and no history, as a reset installs it.
    Reset = #root_meta{revision = 1, committed_at = 5, reset = true, first_entry = 7},
    Empty = #manifest{first_offset = 7, next_offset = 7},
    ?assertEqual(
        {ok, Reset, undefined},
        rabbitmq_stream_s3_manifest:parse_root_meta(
            rabbitmq_stream_s3_manifest:serialize_root(Empty, Reset)
        )
    ).

%% An edit can carry the history, and an edit that does not keeps it.
edit_carries_history(_Config) ->
    History = #manifest_history{
        first = 5, oldest = #manifest_ref{epoch = 1, uid = 1}, oldest_first = 5
    },
    M0 = mk_manifest([0, 1], 200),
    Edit = (rabbitmq_stream_s3_manifest:new_edit(M0))#edit{history = History},
    M1 = rabbitmq_stream_s3_manifest:apply_edit(Edit, M0),
    ?assertEqual(History, M1#manifest.history),
    ?assertEqual(M0#manifest{history = History}, M1),
    M2 = rabbitmq_stream_s3_manifest:apply_edit(rabbitmq_stream_s3_manifest:new_edit(M1), M1),
    ?assertEqual(History, M2#manifest.history).

%% Roots of other versions are rejected, including version 1 roots, which have
%% no epoch history.
root_rejects_other_versions(_Config) ->
    V1 =
        <<?MANIFEST_ROOT_MAGIC, 1:32/unsigned, 0:64, 100:64, 0:64/signed, 1:64/signed, 0:2/unsigned,
            100:70/unsigned, (frag_entry(0))/binary>>,
    ?assertError(
        {unsupported_manifest_root_version, 1}, rabbitmq_stream_s3_manifest:parse_root(V1)
    ),
    <<Magic:4/binary, _:32, Rest/binary>> = V1,
    ?assertError(
        {unsupported_manifest_root_version, 3},
        rabbitmq_stream_s3_manifest:parse_root(<<Magic/binary, 3:32, Rest/binary>>)
    ).

append_epochs_continues_and_extends(_Config) ->
    ?assertEqual([{1, 5}], rabbitmq_stream_s3_manifest:append_epochs([], [{1, 5}])),
    ?assertEqual([{1, 5}], rabbitmq_stream_s3_manifest:append_epochs([{1, 5}], [])),
    %% The fragment continues the last epoch, so its last chunk ID advances.
    ?assertEqual(
        [{1, 5}, {2, 20}],
        rabbitmq_stream_s3_manifest:append_epochs([{1, 5}, {2, 10}], [{2, 20}])
    ),
    %% The fragment continues the last epoch and starts new ones.
    ?assertEqual(
        [{1, 5}, {2, 15}, {3, 20}, {5, 30}],
        rabbitmq_stream_s3_manifest:append_epochs([{1, 5}, {2, 10}], [{2, 15}, {3, 20}, {5, 30}])
    ),
    ?assertEqual(
        [{1, 5}, {3, 20}],
        rabbitmq_stream_s3_manifest:append_epochs([{1, 5}], [{3, 20}])
    ).

append_epochs_rejects_regressions(_Config) ->
    %% An epoch below the last one.
    ?assertError(_, rabbitmq_stream_s3_manifest:append_epochs([{3, 5}], [{2, 10}])),
    %% A chunk ID at or below the last one.
    ?assertError(_, rabbitmq_stream_s3_manifest:append_epochs([{3, 5}], [{3, 5}])),
    ?assertError(_, rabbitmq_stream_s3_manifest:append_epochs([{3, 5}], [{4, 4}])).

apply_edit_sets_epochs_on_append(_Config) ->
    M0 = (mk_manifest([0], 100))#manifest{epochs = [{1, 0}]},
    Edit = (append_edit(1, 100, ?ENTRY_B))#edit{epochs = [{1, 0}, {2, 1}]},
    M1 = rabbitmq_stream_s3_manifest:apply_edit(Edit, M0),
    ?assertEqual([{1, 0}, {2, 1}], M1#manifest.epochs).

%% Rebalance and retention edits carry no epoch history, and must not drop the
%% manifest's.
apply_edit_keeps_epochs_without_append(_Config) ->
    M0 = (mk_manifest([0, 1], 200))#manifest{epochs = [{1, 0}, {2, 1}]},
    Rebalance = #edit{
        first_offset = 0,
        first_timestamp = 0,
        first_last_timestamp = 1,
        next_offset = undefined,
        size = 0,
        entries = ?ENTRY(0, 0, 11, ?MANIFEST_KIND_GROUP, 0, 99),
        pos = 0,
        len = 2 * ?ENTRY_B
    },
    M1 = rabbitmq_stream_s3_manifest:apply_edit(Rebalance, M0),
    ?assertEqual([{1, 0}, {2, 1}], M1#manifest.epochs).

%% Retention keeps the whole history, so a reader that read the removed chunks
%% can still check its position against it.
apply_edit_keeps_epochs_through_retention(_Config) ->
    Offsets = [0, 100, 200, 300],
    M0 = (mk_manifest(Offsets, 400))#manifest{
        next_offset = 400, epochs = [{1, 50}, {2, 150}, {3, 250}, {4, 399}]
    },
    %% Remove the first two fragments: first_offset becomes 200, which epoch 3
    %% covers.
    Edit = #edit{
        first_offset = 200,
        first_timestamp = 2000,
        first_last_timestamp = 2001,
        next_offset = undefined,
        size = -200,
        entries = <<>>,
        pos = 0,
        len = 2 * ?ENTRY_B
    },
    M1 = rabbitmq_stream_s3_manifest:apply_edit(Edit, M0),
    ?assertEqual([{1, 50}, {2, 150}, {3, 250}, {4, 399}], M1#manifest.epochs).

apply_edit_keeps_epochs_when_emptied(_Config) ->
    M0 = (mk_manifest([0, 1], 200))#manifest{epochs = [{1, 0}, {2, 1}]},
    Edit = #edit{
        first_offset = 2,
        first_timestamp = -1,
        first_last_timestamp = -1,
        next_offset = undefined,
        size = -200,
        entries = <<>>,
        pos = 0,
        len = 2 * ?ENTRY_B
    },
    M1 = rabbitmq_stream_s3_manifest:apply_edit(Edit, M0),
    ?assertEqual(<<>>, M1#manifest.entries),
    ?assertEqual([{1, 0}, {2, 1}], M1#manifest.epochs).

well_formed_checks_epochs(_Config) ->
    M = (mk_manifest([0, 100], 200))#manifest{next_offset = 200},
    WF = fun(Epochs) -> rabbitmq_stream_s3_manifest:is_well_formed(M#manifest{epochs = Epochs}) end,
    ?assert(WF([])),
    ?assert(WF([{1, 50}, {2, 199}])),
    %% The last chunk is in the last fragment.
    ?assert(WF([{1, 100}])),
    ?assertNot(WF([{1, 99}])),
    %% Epochs and chunk IDs strictly increase.
    ?assertNot(WF([{2, 50}, {1, 199}])),
    ?assertNot(WF([{1, 50}, {1, 199}])),
    ?assertNot(WF([{1, 150}, {2, 150}])),
    %% Chunk IDs are below next_offset.
    ?assertNot(WF([{1, 200}])),
    %% Entries below first_offset describe chunks that retention removed.
    ?assert(
        rabbitmq_stream_s3_manifest:is_well_formed(
            (mk_manifest([100], 100))#manifest{next_offset = 200, epochs = [{1, 50}, {2, 150}]}
        )
    ),
    %% The last chunk of a manifest that holds chunks is at or above
    %% first_offset.
    ?assertNot(
        rabbitmq_stream_s3_manifest:is_well_formed(
            (mk_manifest([100], 100))#manifest{next_offset = 200, epochs = [{1, 50}]}
        )
    ),
    %% An empty manifest may keep the history of the chunks it held.
    ?assert(
        rabbitmq_stream_s3_manifest:is_well_formed(
            #manifest{first_offset = 5, next_offset = 5, epochs = [{1, 4}]}
        )
    ),
    ?assertNot(
        rabbitmq_stream_s3_manifest:is_well_formed(
            #manifest{first_offset = 5, next_offset = 5, epochs = [{1, 5}]}
        )
    ).

%% ------------------------------------------------------------------
%% Helpers
%% ------------------------------------------------------------------

%% A fragment entry (?ENTRY_B bytes) at the given offset, 100 bytes of data.
frag_entry(Offset) ->
    FirstTs = Offset * 10,
    LastTs = FirstTs + 1,
    Uid = Offset + 1,
    ?ENTRY(Offset, FirstTs, LastTs, ?MANIFEST_KIND_FRAGMENT, 100, Uid).

%% A flat manifest of fragment entries at the given offsets.
mk_manifest(Offsets, TotalSize) ->
    Entries = iolist_to_binary([frag_entry(O) || O <- Offsets]),
    #manifest{
        first_offset = hd(Offsets),
        first_timestamp = hd(Offsets) * 10,
        first_last_timestamp = hd(Offsets) * 10 + 1,
        next_offset = lists:last(Offsets) + 1,
        total_size = TotalSize,
        entries = Entries
    }.

%% An append edit adding one fragment at Offset with Size bytes, landing at Pos.
append_edit(Offset, Size, Pos) ->
    #edit{
        first_offset = 0,
        first_timestamp = 0,
        first_last_timestamp = 1,
        next_offset = Offset + 1,
        size = Size,
        entries = frag_entry(Offset),
        pos = Pos,
        len = 0
    }.

%% A manifest whose root is a single group of four fragments F1..F4 at offsets
%% 0/100/200/300, each 100 bytes, last_ts 1000/2000/3000/4000. build_manifest's
%% GetGroupFun always returns the full, immutable child list regardless of
%% edits applied to the root -- exactly how the real S3 group object behaves.
grouped_manifest() ->
    rabbitmq_stream_s3_test_helpers:build_manifest([
        {group, [
            {fragment, #{offset => 0, size => ?SZ, last_ts => 1000, uid => 1}},
            {fragment, #{offset => 100, size => ?SZ, last_ts => 2000, uid => 2}},
            {fragment, #{offset => 200, size => ?SZ, last_ts => 3000, uid => 3}},
            {fragment, #{offset => 300, size => ?SZ, last_ts => 4000, uid => 4}}
        ]}
    ]).

%% Root = [kilo-group(group[F0,F1], group[F2,F3]), F4]. Fragments at offsets
%% 0/100/200/300 nested two levels deep under the kilo-group, plus a trailing
%% root fragment F4 at 400. last_ts 1000..5000, each 100 bytes (total 500).
kilo_manifest() ->
    rabbitmq_stream_s3_test_helpers:build_manifest([
        {kilo_group, [
            {group, [
                {fragment, #{offset => 0, size => ?SZ, last_ts => 1000}},
                {fragment, #{offset => 100, size => ?SZ, last_ts => 2000}}
            ]},
            {group, [
                {fragment, #{offset => 200, size => ?SZ, last_ts => 3000}},
                {fragment, #{offset => 300, size => ?SZ, last_ts => 4000}}
            ]}
        ]},
        {fragment, #{offset => 400, size => ?SZ, last_ts => 5000}}
    ]).

%% Root = [mega-group(kilo-group(group[F0,F1], group[F2,F3]),
%%                     kilo-group(group[F4,F5], group[F6,F7]))]. Eight fragments
%% at offsets 0..700 nested three levels deep, each 100 bytes (total 800).
mega_manifest() ->
    Frag = fun(O) -> {fragment, #{offset => O, size => ?SZ}} end,
    rabbitmq_stream_s3_test_helpers:build_manifest([
        {mega_group, [
            {kilo_group, [
                {group, [Frag(0), Frag(100)]},
                {group, [Frag(200), Frag(300)]}
            ]},
            {kilo_group, [
                {group, [Frag(400), Frag(500)]},
                {group, [Frag(600), Frag(700)]}
            ]}
        ]}
    ]).

run_cycle(Manifest, Specs, Now, GetGroup) ->
    case rabbitmq_stream_s3_manifest:evaluate_remote_retention(Manifest, Specs, Now, GetGroup) of
        unchanged ->
            {[], Manifest};
        {Edit, Refs} ->
            {Refs, rabbitmq_stream_s3_manifest:apply_edit(Edit, Manifest)}
    end.

fragment_offsets(Refs) ->
    [O || #fragment_ref{offset = O} <- Refs].

group_refs(Refs) ->
    [R || #group_ref{} = R <- Refs].
