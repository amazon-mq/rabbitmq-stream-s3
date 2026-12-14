%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(replica_reader_SUITE).
-moduledoc """
Integration tests for the remote replica reader.

## Barrier techniques

The write flow is asynchronous both in local and remote tiers. Writes are casts
to the `osiris_writer`, and remote replication is a completely background
process. To avoid `timer:sleep/1`, this suite uses _barrier_ techniques: calls
that block the test process until the desired state has been reached.

1. `osiris_writer`: `flush_writer/1` (a local helper wrapping
   `query_replication_state/1`) is a `gen_batch_server:call` that returns
   only after all prior casts (writes) have been processed and records
   have been written to disk.

2. `rabbitmq_stream_s3_replica_reader`: `await_offset/2` blocks the caller
   until the reader has visited the given offset. This means that the offset
   is less than or equal to the `#manifest.next_offset`. This ensures that
   fragments exist on the remote tier, the manifest cache is updated and that
   retention may have been kicked off.

Retention is also asynchronous (a cast to the retention server) but we don't
have a way to form a barrier. To assert the results of retention we use the
`?awaitMatch` macro which is popular for asynchronous assertions in RabbitMQ.
""".

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").
-include_lib("rabbitmq_stream_s3/include/rabbitmq_stream_s3.hrl").
-include_lib("rabbit/include/rabbit_khepri.hrl").

-import_record(rabbitmq_stream_s3, [fragment_ref, manifest_ref]).
-import_record(rabbitmq_stream_s3_history, [manifest_history]).
-import_record(rabbitmq_stream_s3_manifest, [root_meta, manifest]).

-import(rabbitmq_stream_s3_test_helpers, [
    start_writer/2,
    start_writer/3,
    start_cluster/3,
    start_cluster/4,
    start_replica_reader/3,
    reader_config/2,
    read_all/1,
    flush_writer/1,
    seed_log/2,
    build_manifest/1,
    await_offset/2,
    list_fragment_offsets/1,
    list_segment_offsets/1,
    list_segment_offsets/2,
    get_range/1,
    get_range/2
]).

suite() ->
    [{ct_hooks, [rabbitmq_stream_s3_cth]}].

all() ->
    [
        {group, single_node},
        {group, with_replica}
    ].

groups() ->
    [
        {single_node, [], [
            registry_lifecycle,
            uploads_fragments,
            verify_reports_missing_and_unreferenced_objects,
            fragment_spans_segment_boundary,
            range_advances_monotonically,
            retention_reclaims_uploaded_segments,
            sync_triggers_local_retention_on_idle_replica,
            replica_keeps_segments_for_a_manifest_of_another_epoch,
            message_count_reflects_remote_tier,
            resumes_after_restart,
            records_epoch_history,
            lost_transfer_result_recovered_by_deadline,
            large_record_cuts_immediately,
            seed_log_uploads_deterministic,
            local_ahead_discards_manifest,
            upload_path_recovers_from_trimmed_segment,
            reconciliation_fences_the_manifest,
            reconciliation_truncates_a_divergent_tail,
            reconciliation_counts_a_failed_truncation,
            reconciliation_matches_a_leader_that_starts_after_it,
            reconciliation_resets_without_a_common_chunk,
            reconcile_reattaches_orphaned_writer,
            reconcile_reseeds_writer_cache_after_restart,
            stream_deletion_cleans_remote_tier,
            stream_deletion_during_active_upload,
            persist_not_found_stops_reader,
            in_flight_uploads_cancelled_on_stream_deletion,
            discover_attaches_to_existing_writer,
            on_init_writer_tolerates_already_started,
            on_init_writer_survives_missing_reader_sup,
            on_init_writer_survives_reader_sup_shutdown,
            two_layer_supervision_structure,
            duplicate_start_child_no_orphan_supervisor,
            killed_reader_re_registers_and_resumes,
            remote_retention_deletes_fragments,
            remote_retention_on_update,
            remote_retention_survives_multiple_persist_cycles,
            remote_retention_never_deletes_a_committed_object,
            uploads_rebalance_into_group,
            remote_retention_deletes_within_group,
            remote_retention_deletes_all_fragments,
            old_manifest_roots_deleted,
            manifest_history_keeps_roots_and_groups,
            attach_to_stream_with_prior_retention,
            stale_retention_result_is_ignored,
            stale_persist_result_is_ignored,
            stale_group_upload_result_is_ignored
        ]},
        {with_replica, [], [
            replication_happy_path,
            uploads_only_committed_chunks,
            replication_survives_reader_restart,
            reconcile_recovers_replica_after_cache_restart,
            leader_change_truncates_the_remote_tier
        ]}
    ].

init_per_suite(Config) ->
    %% Ensure this node is distributed (required for peer nodes).
    case node() of
        nonode@nohost ->
            {ok, _} = net_kernel:start([ct_writer, shortnames]);
        _ ->
            ok
    end,
    Config.

end_per_suite(Config) ->
    Config.

init_per_group(single_node, Config) ->
    Config;
init_per_group(with_replica, Config) ->
    {Peer, ReplicaNode} = rabbitmq_stream_s3_cth:setup_peer(Config),
    [{peer, Peer}, {replica_node, ReplicaNode} | Config].

end_per_group(single_node, Config) ->
    Config;
end_per_group(with_replica, Config) ->
    peer:stop(?config(peer, Config)),
    Config.

init_per_testcase(TestCase, Config) ->
    StreamId = <<"__", (atom_to_binary(TestCase))/binary, "_1">>,
    WriterCfg = #{
        name => binary_to_list(StreamId),
        epoch => 1,
        replica_nodes => [],
        leader_node => node(),
        reference => StreamId,
        options => #{},
        max_segment_size_bytes => 10_000_000
    },
    [{stream_id, StreamId}, {writer_cfg, WriterCfg} | Config].

end_per_testcase(_TestCase, Config) ->
    %% Stop the writer if still running (cascades to replica reader).
    WriterCfg = ?config(writer_cfg, Config),
    try
        osiris_writer:stop(WriterCfg)
    catch
        _:_ -> ok
    end,
    %% Restore the default API backend in case a test swapped in the fault
    %% backend, and drop any armed fault rules.
    application:set_env(
        rabbitmq_stream_s3, rabbitmq_stream_s3_api, rabbitmq_stream_s3_api_fs
    ),
    try
        rabbitmq_stream_s3_api_fault:reset()
    catch
        _:_ -> ok
    end,
    %% Clean up any per-test app env overrides.
    application:unset_env(rabbitmq_stream_s3, fragment_target_size),
    application:unset_env(rabbitmq_stream_s3, persist_threshold),
    application:unset_env(rabbitmq_stream_s3, transfer_deadline_ms),
    Config.

%% ------------------------------------------------------------------
%% Tests
%% ------------------------------------------------------------------

registry_lifecycle(Config) ->
    StreamId = ?config(stream_id, Config),
    WriterCfg = ?config(writer_cfg, Config),

    _ = start_writer(Config, #{}),

    %% Verify it registered.
    ?assertMatch(
        Pid when is_pid(Pid),
        rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})
    ),

    %% Stop the writer and verify the replica reader unregisters.
    ok = osiris_writer:stop(WriterCfg),
    ?awaitMatch(
        undefined,
        rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
        1000
    ).

on_init_writer_tolerates_already_started(Config) ->
    %% Regression. The writer init hook starts the replica reader,
    %% which is registered by {StreamId, node()} rather than by writer pid. If
    %% a reader already exists for the stream on this node (discover/0 ran
    %% first, or a prior incarnation has not terminated), start_child returns
    %% {error, {already_started, _}}. The hook must tolerate that instead of a
    %% badmatch crashing osiris_log:init/2.
    StreamId = ?config(stream_id, Config),
    Writer = start_writer(Config, #{}),
    %% The hook already started and registered the reader.
    ?assertMatch(
        Pid when is_pid(Pid),
        rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})
    ),
    #{shared := Shared, dir := Dir} = gen_batch_server:call(Writer, get_reader_context),
    Counter = osiris_counters:fetch({osiris_writer, StreamId}),
    HookConfig = (?config(writer_cfg, Config))#{
        shared => Shared,
        dir => Dir,
        counter => Counter,
        remote_config => #{persist_threshold => 1}
    },
    %% Re-invoke the writer init hook against the already-running reader.
    %% Before this fix it exited with {badmatch, {error, {already_started, _}}}.
    Result = rabbitmq_stream_s3_hooks:on_init(writer, Writer, HookConfig),
    ?assertMatch(#{retention := _}, Result).

on_init_writer_survives_missing_reader_sup(Config) ->
    %% Regression for #382. A writer that starts while the plugin stops runs
    %% the init hook after the reader supervisor has gone. The call to the
    %% supervisor exits with noproc, and the hook must not let that exit crash
    %% osiris_log:init/2. Reconciliation then attaches a reader to the writer.
    on_init_without_reader_sup(Config, fun() -> undefined end).

on_init_writer_survives_reader_sup_shutdown(Config) ->
    %% As above, for a reader supervisor that exits with shutdown before it
    %% replies to the call.
    on_init_without_reader_sup(Config, fun() ->
        Pid = spawn(fun() ->
            receive
                {'$gen_call', _, {start_child, _}} -> exit(shutdown)
            after 5_000 -> exit(start_child_not_received)
            end
        end),
        true = register(rabbitmq_stream_s3_replica_reader_sup, Pid),
        Pid
    end).

on_init_without_reader_sup(Config, StartStandIn) ->
    Sup = rabbitmq_stream_s3_replica_reader_sup,
    StreamId = ?config(stream_id, Config),
    Writer = start_writer(Config, #{}),
    #{shared := Shared, dir := Dir} = gen_batch_server:call(Writer, get_reader_context),
    Counter = osiris_counters:fetch({osiris_writer, StreamId}),
    HookConfig = (?config(writer_cfg, Config))#{
        shared => Shared,
        dir => Dir,
        counter => Counter
    },
    SupPid = whereis(Sup),
    %% The periodic reconciler would attach a reader and send the hook down the
    %% already_started branch instead.
    Reconciler = whereis(rabbitmq_stream_s3_reconciler),
    is_pid(Reconciler) andalso sys:suspend(Reconciler),
    try
        ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
        ok = rabbitmq_stream_s3_replica_reader_sup:stop_child(ReaderPid),
        true = unregister(Sup),
        StandIn = StartStandIn(),
        try
            Result = rabbitmq_stream_s3_hooks:on_init(writer, Writer, HookConfig),
            ?assertMatch(#{retention := _}, Result),
            ?assertEqual(
                undefined,
                rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})
            ),
            ?assertNot(is_pid(StandIn) andalso is_process_alive(StandIn))
        after
            restore_registered_name(Sup, SupPid, StandIn)
        end
    after
        is_pid(Reconciler) andalso sys:resume(Reconciler)
    end,
    ok = rabbitmq_stream_s3_hooks:reconcile(),
    ?assertMatch(
        Pid when is_pid(Pid),
        rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})
    ).

restore_registered_name(Name, Pid, StandIn) ->
    case whereis(Name) of
        Pid ->
            ok;
        undefined ->
            true = register(Name, Pid);
        StandIn ->
            true = unregister(Name),
            exit(StandIn, kill),
            true = register(Name, Pid);
        _Restarted ->
            ok
    end.

two_layer_supervision_structure(Config) ->
    %% The replica reader is supervised in two layers: the factory
    %% (rabbitmq_stream_s3_replica_reader_sup) has one per-stream supervisor
    %% (rabbitmq_stream_s3_stream_sup) child per stream, and the reader worker
    %% lives under that per-stream supervisor. This isolates each stream's
    %% restart budget.
    StreamId = ?config(stream_id, Config),
    _ = start_writer(Config, #{}),
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(ReaderPid)),

    %% The factory's direct child is a supervisor, not the reader worker.
    FactoryChildren = supervisor:which_children(rabbitmq_stream_s3_replica_reader_sup),
    ?assertMatch([{_, _, supervisor, [rabbitmq_stream_s3_stream_sup]}], FactoryChildren),
    [{_, StreamSupPid, supervisor, _}] = FactoryChildren,
    ?assert(is_pid(StreamSupPid)),
    ?assertNotEqual(ReaderPid, StreamSupPid),

    %% The reader worker lives one level down, under the per-stream supervisor.
    StreamSupChildren = supervisor:which_children(StreamSupPid),
    ?assertMatch(
        [{rabbitmq_stream_s3_replica_reader, ReaderPid, worker, _}],
        StreamSupChildren
    ).

duplicate_start_child_no_orphan_supervisor(Config) ->
    %% A second start_child for a stream that already has a registered reader
    %% returns {error, {already_started, Pid}} with the existing reader pid,
    %% and does not leave an orphaned per-stream supervisor under the factory.
    StreamId = ?config(stream_id, Config),
    Writer = start_writer(Config, #{}),
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(ReaderPid)),
    [_] = supervisor:which_children(rabbitmq_stream_s3_replica_reader_sup),

    %% Build a config equivalent to what the writer hook would pass, and try to
    %% start a second reader for the same stream.
    #{shared := Shared, dir := Dir} = gen_batch_server:call(Writer, get_reader_context),
    Counter = osiris_counters:fetch({osiris_writer, StreamId}),
    DupConfig = #{
        stream => StreamId,
        writer_pid => Writer,
        dir => iolist_to_binary(Dir),
        shared => Shared,
        counter => Counter,
        reference => StreamId,
        epoch => 1,
        persist_threshold => 1
    },
    ?assertEqual(
        {error, {already_started, ReaderPid}},
        rabbitmq_stream_s3_replica_reader_sup:start_child(DupConfig)
    ),

    %% The factory still has exactly one per-stream supervisor: the duplicate
    %% start did not leak an orphan.
    ?assertMatch([_], supervisor:which_children(rabbitmq_stream_s3_replica_reader_sup)),
    %% The original reader is untouched and still registered.
    ?assertEqual(ReaderPid, rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})).

killed_reader_re_registers_and_resumes(Config) ->
    %% Regression for #222. An untrappable reader death (here exit/2 with kill,
    %% standing in for an OOM kill or brutal_kill) skips terminate/2, so the
    %% reader never unregisters and leaves a stale {StreamId, DeadPid} entry in
    %% the registry. The per-stream supervisor restarts the reader, whose init
    %% must reclaim that stale entry and re-register. Before the fix the restart
    %% got `no` from register_name and exited during init, wedging the stream.
    StreamId = ?config(stream_id, Config),

    Writer = start_writer(Config, #{fragment_target_size => 500}),
    lists:foreach(
        fun(_) -> osiris_writer:write(Writer, <<"first generation data">>) end,
        lists:seq(1, 100)
    ),
    ok = await_offset(StreamId, 50),
    {0, RangeBeforeKill} = get_range(Config),

    OldReader = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(OldReader)),

    %% Kill the reader untrappably: terminate/2 does not run, so the stale entry
    %% survives and is still pointing at the now-dead pid.
    ReaderMon = monitor(process, OldReader),
    true = exit(OldReader, kill),
    receive
        {'DOWN', ReaderMon, process, OldReader, killed} -> ok
    after 5000 ->
        ct:fail("reader did not die after exit(Pid, kill)")
    end,

    %% The per-stream supervisor restarts the reader. The new reader reclaims
    %% the stale entry and re-registers under a fresh pid.
    ?awaitMatch(
        P when is_pid(P) andalso P =/= OldReader,
        rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
        5000
    ),

    %% The stream keeps tiering: more data uploads and the range advances past
    %% where it was when the reader died.
    lists:foreach(
        fun(_) -> osiris_writer:write(Writer, <<"second generation data">>) end,
        lists:seq(1, 100)
    ),
    ok = await_offset(StreamId, RangeBeforeKill + 50),
    {0, RangeAfterRestart} = get_range(Config),
    ?assert(RangeAfterRestart > RangeBeforeKill).

uploads_fragments(Config) ->
    StreamId = ?config(stream_id, Config),

    Writer = start_writer(Config, #{fragment_target_size => 500}),

    %% Write enough data for multiple fragments.
    lists:foreach(
        fun(_) -> osiris_writer:write(Writer, <<"payload that is reasonably sized">>) end,
        lists:seq(1, 200)
    ),
    flush_writer(Writer),

    %% Barrier: wait for replica reader to upload past all written data.
    ok = await_offset(StreamId, 199),

    %% Multiple fragments produced.
    Fragments = list_fragment_offsets(Config),
    ?assert(length(Fragments) >= 2),

    %% Range starts at 0 and covers all data.
    {0, NextOffset} = get_range(Config),
    ?assert(NextOffset >= 200).

%% stream_s3_verify finds nothing wrong with a stream the writer uploaded, then
%% reports a deleted fragment as missing and an object no root references as
%% unreferenced.
verify_reports_missing_and_unreferenced_objects(Config) ->
    StreamId = ?config(stream_id, Config),
    Writer = start_writer(Config, #{fragment_target_size => 500}),
    lists:foreach(
        fun(_) -> osiris_writer:write(Writer, <<"payload that is reasonably sized">>) end,
        lists:seq(1, 200)
    ),
    flush_writer(Writer),
    ok = await_offset(StreamId, 199),

    {ok, #{missing := [], unreferenced := [], referenced := Referenced}} =
        rabbitmq_stream_s3_verify:verify_for(StreamId),
    ?assert(Referenced >= 2),

    [Offset | _] = list_fragment_offsets(Config),
    DataDir = filename:join([
        ?config(remote_dir, Config), "rabbitmq", "stream", binary_to_list(StreamId), "data"
    ]),
    [Deleted] = filelib:wildcard(
        filename:join(DataDir, lists:flatten(io_lib:format("~20..0b.*", [Offset])))
    ),
    ok = file:delete(Deleted),
    Orphan = rabbitmq_stream_s3:fragment_key(StreamId, 999_999, 16#0badf00d),
    ok = rabbitmq_stream_s3_api:put(Orphan, <<"orphan">>),

    {ok, #{missing := [Missing], unreferenced := [Orphan]}} =
        rabbitmq_stream_s3_verify:verify_for(StreamId),
    ?assertEqual(filename:basename(Deleted), filename:basename(binary_to_list(Missing))).

fragment_spans_segment_boundary(Config) ->
    StreamId = ?config(stream_id, Config),

    %% 500-byte segments, 1500-byte fragment target.
    %% Each record is 300 bytes. With flush_writer between writes,
    %% each write becomes its own chunk. A chunk + header exceeds 500
    %% bytes so each segment holds exactly one chunk. The fragment
    %% target requires at least 3 chunks, therefore at least 3 segments.
    Record = binary:copy(<<"x">>, 300),
    Writer = start_writer(Config, #{max_segment_size_bytes => 500}, #{
        fragment_target_size => 1500
    }),

    [
        begin
            osiris_writer:write(Writer, Record),
            flush_writer(Writer)
        end
     || _ <- lists:seq(1, 12)
    ],

    ok = await_offset(StreamId, 8),

    %% With one chunk per segment and a 1500-byte fragment target,
    %% each fragment must span multiple segments. Two fragments
    %% confirms the reader crossed segment boundaries.
    Fragments = list_fragment_offsets(Config),
    ?assert(length(Fragments) >= 2),
    [0, Second | _] = Fragments,
    ?assert(Second >= 2).

range_advances_monotonically(Config) ->
    StreamId = ?config(stream_id, Config),

    Writer = start_writer(Config, #{fragment_target_size => 500}),

    %% Write in batches, barrier after each, verify range advances.
    lists:foreach(
        fun(_) -> osiris_writer:write(Writer, <<"monotonic range test data!!">>) end,
        lists:seq(1, 100)
    ),
    ok = await_offset(StreamId, 50),
    {0, N1} = get_range(Config),
    ?assert(N1 >= 50),

    lists:foreach(
        fun(_) -> osiris_writer:write(Writer, <<"monotonic range test data!!">>) end,
        lists:seq(1, 100)
    ),
    ok = await_offset(StreamId, 150),
    {0, N2} = get_range(Config),
    ?assert(N2 > N1).

retention_reclaims_uploaded_segments(Config) ->
    StreamId = ?config(stream_id, Config),

    Writer = start_writer(Config, #{max_segment_size_bytes => 5000}, #{
        fragment_target_size => 10000
    }),

    %% Write enough to produce a fragment and advance the range.
    Record = binary:copy(<<"x">>, 50),
    lists:foreach(
        fun(_) -> osiris_writer:write(Writer, Record) end,
        lists:seq(1, 501)
    ),
    %% Barrier: ensure all messages are written.
    flush_writer(Writer),
    Segments = list_segment_offsets(Config),
    ?assert(length(Segments) > 1),

    %% Replica reader barrier: await fragment upload.
    CurrentSegment = lists:last(Segments),
    await_offset(StreamId, CurrentSegment),
    Fragments = list_fragment_offsets(Config),
    ?assert(length(Fragments) > 1),

    %% Retention reclaims every segment below the one that holds the
    %% manifest's last chunk.
    ?awaitMatch(
        true,
        list_segment_offsets(Config) =:= retained_segments(Segments, Config),
        1_000
    ).

%% The local segments manifest-driven local retention keeps: the one that holds
%% the manifest's last chunk and every later one.
retained_segments(Segments, Config) ->
    {_, NextOffset} = get_range(Config),
    Holder = lists:max([S || S <- Segments, S < NextOffset]),
    [S || S <- Segments, S >= Holder].

sync_triggers_local_retention_on_idle_replica(Config) ->
    {Segments, Member, _Counter} = sync_replica_in_epoch(Config, 1),
    %% The sync alone (no edits, no new writes) reclaims the older local
    %% segments, keeping the one that holds the manifest's last chunk.
    ?awaitMatch(
        true,
        list_segment_offsets(Config) =:= retained_segments(Segments, Config),
        5000
    ),
    ?assert(length(list_segment_offsets(Config)) < length(Segments)),
    exit(Member, kill).

%% A replica in a newer epoch than the manifest it holds keeps its segments:
%% after a leader change its chunks at those offsets may not be the chunks the
%% manifest describes.
replica_keeps_segments_for_a_manifest_of_another_epoch(Config) ->
    {Segments, Member, Counter} = sync_replica_in_epoch(Config, 2),
    %% The retention run sets the member's segment count when it completes.
    ?awaitMatch(
        N when N =:= length(Segments),
        counters:get(Counter, ?C_OSIRIS_LOG_SEGMENTS),
        5000
    ),
    ?assertEqual(Segments, list_segment_offsets(Config)),
    exit(Member, kill).

%% Seed a multi-segment log, register it as a replica in `MemberEpoch' and sync
%% it a manifest of epoch 1 covering the whole log.
sync_replica_in_epoch(Config, MemberEpoch) ->
    %% #75 (replica node, the scenario the issue describes). A replica that was
    %% offline, rejoins and receives a full manifest sync, then sees its stream
    %% go idle, must reclaim the local segments already durable in the remote
    %% tier. On a replica, retention is otherwise only driven by edits that
    %% advance next_offset; a sync establishes the manifest wholesale and so
    %% never triggered retention before this fix.
    StreamId = ?config(stream_id, Config),

    %% Seed a real multi-segment local log: three older segments plus an active
    %% one. seed_log writes directly to disk, bypassing the writer.
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    Segments = list_segment_offsets(Config),
    ?assert(length(Segments) > 1),

    %% Register a replica context for this stream pointing at the seeded log,
    %% as the acceptor hook does on a replica node.
    WriterCfg = ?config(writer_cfg, Config),
    OsirisDir = ?config(osiris_dir, Config),
    Dir = filename:join(OsirisDir, maps:get(name, WriterCfg)),
    Shared = osiris_log_shared:new(),
    Counter = counters:new(5, []),
    Member = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    ok = rabbitmq_stream_s3_manifest_replica:register_replica_context(
        StreamId, Member, Dir, Shared, Counter, MemberEpoch
    ),

    %% Build a manifest covering all the seeded data (next_offset = end of log)
    %% and sync it, as a writer would to a rejoining replica. No edits follow.
    {Manifest, _} = build_manifest([
        {fragment, #{offset => 0, size => 1000}}
    ]),
    Covering = Manifest#manifest{next_offset = NextOffset},
    ok = rabbitmq_stream_s3_manifest_replica:sync(StreamId, 0, 1, Covering),
    {Segments, Member, Counter}.

message_count_reflects_remote_tier(Config) ->
    StreamId = ?config(stream_id, Config),

    _Writer = start_writer(Config, #{max_segment_size_bytes => 5000}, #{
        fragment_target_size => 10000
    }),

    %% Write enough to produce multiple segments and fragments.
    Record = binary:copy(<<"x">>, 50),
    lists:foreach(
        fun(_) -> osiris_writer:write(_Writer, Record) end,
        lists:seq(1, 501)
    ),
    flush_writer(_Writer),
    ?assert(length(list_segment_offsets(Config)) > 1),

    %% Wait for uploads to advance past the first segment.
    CurrentSegment = lists:last(list_segment_offsets(Config)),
    await_offset(StreamId, CurrentSegment),

    %% Wait for local retention to trim uploaded segments.
    Segments = list_segment_offsets(Config),
    ?awaitMatch(
        true,
        list_segment_offsets(Config) =:= retained_segments(Segments, Config),
        1_000
    ),

    %% After local retention, the first remaining segment's offset is the local
    %% tier's first offset and must be > 0 (earlier segments were trimmed). The
    %% manifest covers from offset 0, so the counter should report 0 (the
    %% manifest's first_offset), not the local segment offset.
    [LocalFirst | _] = list_segment_offsets(Config),
    ?assert(LocalFirst > 0),

    #manifest{first_offset = ManifestFirst} =
        rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId),

    %% The counter must report the manifest's first_offset (the overall
    %% stream first), not the local segment's first offset. This is what
    %% rabbit_osiris_metrics reads for the management UI message count.
    ?awaitMatch(
        #{first_offset := FO} when FO =:= ManifestFirst,
        osiris_counters:overview({osiris_writer, StreamId}),
        1_000
    ),
    ?assert(ManifestFirst < LocalFirst).

resumes_after_restart(Config) ->
    StreamId = ?config(stream_id, Config),
    WriterCfg = ?config(writer_cfg, Config),

    Writer1 = start_writer(Config, #{fragment_target_size => 500}),

    lists:foreach(
        fun(_) -> osiris_writer:write(Writer1, <<"first generation data">>) end,
        lists:seq(1, 100)
    ),
    ok = await_offset(StreamId, 50),
    {0, RangeAfterFirst} = get_range(Config),
    FragmentsAfterFirst = length(list_fragment_offsets(Config)),

    %% Stop and restart immediately, without waiting for cleanup.
    ok = osiris_writer:stop(WriterCfg),
    Writer2 = start_writer(Config, #{fragment_target_size => 500}),

    lists:foreach(
        fun(_) -> osiris_writer:write(Writer2, <<"second generation data">>) end,
        lists:seq(1, 100)
    ),
    ok = await_offset(StreamId, RangeAfterFirst + 50),

    %% Range continued from where it was, not from 0.
    {0, RangeAfterSecond} = get_range(Config),
    ?assert(RangeAfterSecond > RangeAfterFirst),

    %% No duplicate fragments (new fragments were appended, not re-uploaded).
    ?assert(length(list_fragment_offsets(Config)) > FragmentsAfterFirst).

%% The committed root records the last uploaded chunk of each writer epoch.
records_epoch_history(Config) ->
    StreamId = ?config(stream_id, Config),
    WriterCfg = ?config(writer_cfg, Config),

    Writer1 = start_writer(Config, #{fragment_target_size => 500}),
    [osiris_writer:write(Writer1, <<"epoch one">>) || _ <- lists:seq(1, 100)],
    flush_writer(Writer1),
    ok = await_offset(StreamId, 50),
    ok = osiris_writer:stop(WriterCfg),

    Writer2 = start_writer(Config, #{epoch => 2}, #{fragment_target_size => 500}),
    [osiris_writer:write(Writer2, <<"epoch two">>) || _ <- lists:seq(1, 100)],
    flush_writer(Writer2),
    ok = await_offset(StreamId, 150),

    {ok, #{uid := Uid, epoch := 2, revision := Rev}} = rabbitmq_stream_s3_db:get(StreamId),
    Key = rabbitmq_stream_s3:manifest_key(
        StreamId, #manifest_ref{revision = Rev, epoch = 2, uid = Uid}
    ),
    {ok, Data} = rabbitmq_stream_s3_api:get(Key, #{}),
    #manifest{next_offset = N, epochs = Epochs} = rabbitmq_stream_s3_manifest:parse_root(Data),
    %% Every epoch-one chunk was uploaded before the first epoch-two chunk, so
    %% the last epoch-one chunk is the last of the first 100 records.
    ?assertMatch([{1, E1}, {2, E2}] when E1 < 100 andalso E2 >= 100 andalso E2 < N, Epochs),
    ?assertEqual(
        Epochs, (rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId))#manifest.epochs
    ).

large_record_cuts_immediately(Config) ->
    StreamId = ?config(stream_id, Config),

    %% Fragment target is 1000 bytes. A single 2000-byte record exceeds it.
    Record = binary:copy(<<"L">>, 2000),
    Writer = start_writer(Config, #{}, #{fragment_target_size => 1000}),

    osiris_writer:write(Writer, Record),
    flush_writer(Writer),

    %% One record, one chunk, one fragment.
    ok = await_offset(StreamId, 1),
    ?assertEqual([0], list_fragment_offsets(Config)).

%% Regression for the governor-transfer-liveness issue: a submitted transfer
%% whose result never comes back (governor crash dropping a queued submission,
%% an externally killed upload task, or a lost message) must not pin the
%% in-flight queue head forever. The reader arms a per-transfer deadline and,
%% on expiry, resubmits under the same reference so the pipeline stays live.
%%
%% The test stands a controllable process in for the governor. It drops the
%% first submission of each reference (simulating a lost result) and serves the
%% resubmission normally. Without the reader-side deadline, await_offset would
%% hang on the dropped first submission.
lost_transfer_result_recovered_by_deadline(Config) ->
    StreamId = ?config(stream_id, Config),
    %% Short deadline so the resubmit happens quickly. Correctness does not
    %% depend on the value (a spurious early resubmit is safe); this only keeps
    %% the test fast.
    application:set_env(rabbitmq_stream_s3, transfer_deadline_ms, 300),

    Self = self(),
    ok = supervisor:terminate_child(rabbitmq_stream_s3_sup, rabbitmq_stream_s3_governor),
    Interceptor = spawn(fun() -> governor_interceptor(Self, #{}) end),
    true = register(rabbitmq_stream_s3_governor, Interceptor),

    try
        %% One 2000-byte record with a 1000-byte target cuts exactly one
        %% fragment, hence exactly one transfer reference.
        Writer = start_writer(Config, #{}, #{fragment_target_size => 1000}),
        osiris_writer:write(Writer, binary:copy(<<"L">>, 2000)),
        flush_writer(Writer),

        %% Returns only because the deadline fired and the resubmission was
        %% served. Generous timeout: 300ms deadline + a fast FS upload.
        ok = rabbitmq_stream_s3_test_helpers:await_offset(StreamId, 1, 5000),
        ?assertEqual([0], list_fragment_offsets(Config)),

        %% Confirm the same reference was submitted twice: dropped, then served.
        receive
            {interceptor_resubmitted, _Ref} -> ok
        after 5000 ->
            ct:fail("governor interceptor never received a resubmission")
        end
    after
        try
            unregister(rabbitmq_stream_s3_governor)
        catch
            error:badarg -> ok
        end,
        exit(Interceptor, kill),
        %% Restore the real governor for subsequent tests.
        {ok, _} = supervisor:restart_child(
            rabbitmq_stream_s3_sup, rabbitmq_stream_s3_governor
        )
    end.

%% Stand-in for the governor process. Speaks the same cast protocol
%% (gen_server:cast wraps the request in {'$gen_cast', _}). Drops the first
%% submission of each reference (no reply, simulating a lost transfer_result)
%% and serves every later submission of a reference it has already seen by
%% running the upload closure and replying, exactly as the governor does.
governor_interceptor(Test, Seen) ->
    receive
        {'$gen_cast', {submit, Fun, _Size, ReplyTo, Ref}} ->
            case maps:is_key(Ref, Seen) of
                false ->
                    governor_interceptor(Test, Seen#{Ref => dropped});
                true ->
                    _ = spawn(fun() ->
                        Result =
                            try
                                Fun()
                            catch
                                C:R -> {error, {C, R}}
                            end,
                        ReplyTo ! {transfer_result, Ref, Result}
                    end),
                    Test ! {interceptor_resubmitted, Ref},
                    governor_interceptor(Test, Seen)
            end;
        _Other ->
            governor_interceptor(Test, Seen)
    end.

seed_log_uploads_deterministic(Config) ->
    %% Seed: 2 segments, 3 chunks each, 200 bytes payload per chunk.
    %% Fragment target: 500 bytes.
    %% Chunks 0+1+2 = 600 bytes >= 500 -> cut after chunk 2 (fragment at offset 0).
    %% Chunks 3+4+5 = 600 bytes >= 500 -> cut after chunk 5 (fragment at offset 3).
    %% Result: exactly 2 fragments at offsets [0, 3].
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [
            {chunk, #{size => 200}},
            {chunk, #{size => 200}},
            {chunk, #{size => 200}}
        ]},
        {segment, [
            {chunk, #{size => 200}},
            {chunk, #{size => 200}},
            {chunk, #{size => 200}}
        ]}
    ]),

    ?assertEqual(6, NextOffset),

    Writer = start_writer(Config, #{}, #{fragment_target_size => 500}),
    flush_writer(Writer),

    ok = await_offset(Config, NextOffset),

    ?assertEqual([0, 3], list_fragment_offsets(Config)),
    {0, N} = get_range(Config),
    ?assertEqual(6, N).

local_ahead_discards_manifest(Config) ->
    StreamId = ?config(stream_id, Config),

    %% Phase 1: seed, upload, confirm fragments exist.
    #{next_offset := N1} = seed_log(Config, [
        {segment, [{chunk, #{records => 10, size => 600}}]},
        {segment, [{chunk, #{records => 10, size => 600}}]}
    ]),
    Writer = start_writer(
        Config, #{max_segment_size_bytes => 5000, retention => [{max_bytes, 10000}]}, #{
            fragment_target_size => 500
        }
    ),
    flush_writer(Writer),
    await_offset(Config, N1),
    OldFragments = list_fragment_offsets(Config),
    ?assert(length(OldFragments) > 0),

    %% Phase 2: stop replica reader, write until retention deletes old segments.
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ok = rabbitmq_stream_s3_replica_reader_sup:stop_child(ReaderPid),
    ?assertEqual(undefined, rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})),

    Record = binary:copy(<<"x">>, 500),
    lists:foreach(
        fun(_) ->
            osiris_writer:write(Writer, Record),
            flush_writer(Writer)
        end,
        lists:seq(1, 50)
    ),
    %% Wait for retention to reclaim the seeded segments (offsets 0 and 10).
    ?awaitMatch(
        [S | _] when S > 10,
        list_segment_offsets(Config),
        1000
    ),

    %% Phase 3: restart replica reader. It should discard old manifest and upload new data.
    _ = start_replica_reader(Writer, Config, #{fragment_target_size => 500}),

    %% Wait for the reader to durably upload fresh data.
    %%
    %% An await_offset barrier cannot be used here: the reset installs an empty
    %% manifest whose next_offset equals the local log's first *readable* chunk
    %% id, which the test cannot compute a priori (it can exceed the segment-file
    %% offset reported by list_segment_offsets). Any offset the test could name is
    %% therefore satisfied vacuously by the empty reset manifest, before a single
    %% fresh fragment uploads, racing the assertions below against the in-flight
    %% uploads. Instead wait directly for the observable outcome: at least one
    %% fragment that is not one of the pre-restart fragments appears in the remote
    %% tier.
    ?awaitMatch(
        [_ | _],
        [F || F <- list_fragment_offsets(Config), not lists:member(F, OldFragments)],
        5000
    ),

    %% Old fragments should be gone (deleted asynchronously by the replica reader).
    ?awaitMatch(
        [],
        [F || F <- OldFragments, lists:member(F, list_fragment_offsets(Config))],
        1000
    ),
    %% New fragments exist and start above the discarded phase-1 range: the reset
    %% re-tiered from the local floor, not from offset 0. The exact floor is not
    %% asserted because it is the local log's first readable chunk id at reset
    %% time, which the test cannot compute and which local retention keeps
    %% advancing; asserting it is above the highest pre-restart fragment offset
    %% captures the intent without racing retention.
    NewFragments = list_fragment_offsets(Config),
    ?assert(length(NewFragments) > 0),
    ?assert(hd(NewFragments) > lists:max(OldFragments)).

upload_path_recovers_from_trimmed_segment(Config) ->
    %% Issue #225, mid-stream path: while a fragment upload is in flight, user
    %% retention trims the local segment backing it, so the upload can never
    %% succeed. The reader must recover (reset to the local floor and resume),
    %% not stall the manifest forever. The fault backend holds the upload at
    %% stream_put - before it reads the segment - so the trim is deterministic.
    StreamId = ?config(stream_id, Config),
    ok = application:set_env(
        rabbitmq_stream_s3, rabbitmq_stream_s3_api, rabbitmq_stream_s3_api_fault
    ),
    ok = rabbitmq_stream_s3_api_fault:setup(),
    %% Keep the transfer deadline well clear of the block window so recovery
    %% fires via the upload's enoent, not the deadline path.
    ok = application:set_env(rabbitmq_stream_s3, transfer_deadline_ms, 60_000),

    Writer = start_writer(
        Config,
        #{max_segment_size_bytes => 2000, retention => [{max_bytes, 20000}]},
        #{fragment_target_size => 1000}
    ),
    #{shared := Shared} = gen_batch_server:call(Writer, get_reader_context),
    Record = binary:copy(<<"x">>, 500),
    Write = fun(N) ->
        lists:foreach(fun(_) -> ok = osiris_writer:write(Writer, Record) end, lists:seq(1, N)),
        flush_writer(Writer)
    end,

    %% Batch A (under max_bytes): fully drain it so the baseline manifest
    %% next_offset is known and the next upload starts exactly there.
    Write(20),
    ok = await_offset(Config, 20),
    {_, NextA} = get_range(Config),

    %% Arm a one-shot block on the next fragment upload (the one at NextA), then
    %% write so its upload parks at stream_put (before it reads the segment).
    Ref = rabbitmq_stream_s3_api_fault:block_once(stream_put, StreamId),
    Write(5),
    TaskPid = rabbitmq_stream_s3_api_fault:await_blocked(Ref, 10_000),

    %% Write a lot more: user retention (max_bytes) trims the un-tiered backlog,
    %% including the segment backing the blocked upload (the oldest, at NextA),
    %% lifting the local floor above the stalled manifest next_offset.
    Write(80),
    ?awaitMatch(F when F > NextA, osiris_log_shared:first_chunk_id(Shared), 10_000),

    %% Release the blocked upload: it now reads a trimmed segment, fails enoent,
    %% and the reader recovers by resetting to the local floor instead of
    %% stalling the manifest at NextA forever.
    ok = rabbitmq_stream_s3_api_fault:release(TaskPid, Ref),

    %% This recovery counts exactly once. The upload path recovers by restarting
    %% through resolve_and_start/1 -> start_reading0/1, whose local-ahead clause
    %% re-opens at the same stale next_offset and does the counting; incrementing
    %% on the upload path as well would report this single event as two. The count
    %% is the documented signal for telling a benign one-shot recovery from a
    %% sustained retention-outruns-upload loop (#356), so inflating it is not
    %% cosmetic.
    %%
    %% Assert on the first nonzero reading rather than a final total: continued
    %% writing under this test's tight max_bytes retention can legitimately drive
    %% a second recovery, so the total is not deterministic. The first nonzero
    %% reading is: a double increment happens entirely within one reader callback,
    %% so no external observer can ever see 1 when both fire.
    ?assertEqual(1, await_first_nonzero(Config, local_log_ahead_recoveries, 5_000)),

    %% Keep writing so the reset reader is driven by osiris offset notifications
    %% to drain and re-upload (in #225 writes are continuous). No permanent
    %% stall: the manifest leaves NextA and advances past it.
    ?awaitMatch(
        {_, N} when N > NextA,
        begin
            Write(5),
            get_range(Config)
        end,
        5_000
    ).

%% Six one-chunk segments in epoch 1, uploaded as fragments [0, 3) and [3, 6).
%% The chunks are in one segment, so local retention keeps all of them, and a
%% test can cut the local log after any of them.
seed_two_fragments(Config) ->
    #{next_offset := 6} = seed_log(Config, [
        {segment, [{chunk, #{records => 1, size => 300}} || _ <- lists:seq(1, 6)]}
    ]),
    Writer = start_writer(Config, #{}, #{fragment_target_size => 700}),
    flush_writer(Writer),
    await_offset(Config, 6),
    ?assertEqual([0, 3], list_fragment_offsets(Config)),
    ok = osiris_writer:stop(?config(writer_cfg, Config)).

%% A new writer whose log is the same as the old one's matches the manifest, and
%% still commits it in its own epoch, so a deposed reader cannot commit after.
reconciliation_fences_the_manifest(Config) ->
    StreamId = ?config(stream_id, Config),
    seed_two_fragments(Config),
    {ok, #{epoch := 1, revision := Rev}} = rabbitmq_stream_s3_db:get(StreamId),
    _ = start_writer(Config, #{epoch => 2}, #{fragment_target_size => 700}),
    ?awaitMatch({ok, #{epoch := 2}}, rabbitmq_stream_s3_db:get(StreamId), 5000),
    {ok, #{revision := Rev2}} = rabbitmq_stream_s3_db:get(StreamId),
    ?assertEqual(Rev + 1, Rev2),
    ?awaitMatch(
        {#manifest{next_offset = 6, epochs = [{1, 5}]}, 2},
        rabbitmq_stream_s3_manifest_replica:get_manifest_and_epoch(StreamId),
        5000
    ),
    ?assertEqual([0, 3], list_fragment_offsets(Config)).

%% The new writer lost chunk 5, which the old writer uploaded, and writes its own
%% chunks from offset 5 in epoch 2. The manifest is cut after chunk 4: fragment
%% [3, 6) is replaced by its prefix [3, 5), and the new chunks follow it.
reconciliation_truncates_a_divergent_tail(Config) ->
    StreamId = ?config(stream_id, Config),
    seed_two_fragments(Config),
    [Old] = fragment_files(Config, 3),
    {ok, OldObject} = file:read_file(Old),
    truncate_local_log(Config, {1, 4}),

    %% Small segments, so that once the new chunks are uploaded local retention
    %% can drop the seeded segment and the read below goes to the remote tier.
    Writer = start_writer(
        Config, #{epoch => 2, max_segment_size_bytes => 500}, #{fragment_target_size => 700}
    ),
    ?awaitMatch(
        {#manifest{next_offset = 5, epochs = [{1, 4}]}, 2},
        rabbitmq_stream_s3_manifest_replica:get_manifest_and_epoch(StreamId),
        5000
    ),
    %% The replaced fragment is deleted once the truncation is committed.
    ?awaitMatch([_], fragment_files(Config, 3), 5000),
    [New] = fragment_files(Config, 3),
    ?assertNotEqual(Old, New),
    {ok, NewObject} = file:read_file(New),
    %% The new object is the old object's header and first two chunks, then the
    %% first two index records. Index positions are relative to the end of the
    %% header.
    OldIndex = binary:part(
        OldObject, byte_size(OldObject) - 3 * ?INDEX_RECORD_B, 3 * ?INDEX_RECORD_B
    ),
    <<3:64, _:64, _:32, 4:64, _:64, _:32, 5:64, _:64, Pos5:32>> = OldIndex,
    ?assertEqual(
        <<
            (binary:part(OldObject, 0, ?SEGMENT_HEADER_B + Pos5))/binary,
            (binary:part(OldIndex, 0, 2 * ?INDEX_RECORD_B))/binary
        >>,
        NewObject
    ),

    %% Tiering continues on the new timeline.
    [
        begin
            osiris_writer:write(Writer, binary:copy(<<"n">>, 300)),
            flush_writer(Writer)
        end
     || _ <- lists:seq(1, 3)
    ],
    await_offset(Config, 8),
    ?assertMatch(
        #manifest{epochs = [{1, 4}, {2, 7}]},
        rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId)
    ),
    ?assertEqual([0, 3, 5], list_fragment_offsets(Config)),

    %% A consumer reads both timelines' kept chunks back, the first ones from
    %% the remote tier through the rewritten fragment.
    ReaderCfg = reader_config(Writer, Config),
    #{shared := Shared} = ReaderCfg,
    ?awaitMatch(F when F > 0, osiris_log_shared:first_chunk_id(Shared), 5000),
    {ok, Reader} = rabbitmq_stream_s3_log_reader:init_offset_reader(0, ReaderCfg),
    ?assertEqual(remote, rabbitmq_stream_s3_log_reader:mode(Reader)),
    ?assertEqual(8, length(read_all(Reader))).

%% The new writer's log starts right after the manifest, in a later epoch: user
%% retention trimmed the segment holding the manifest's last chunk before the
%% writer's replica reader reconciled. The manifest only holds committed chunks,
%% so it is kept, and tiering continues from it.
reconciliation_matches_a_leader_that_starts_after_it(Config) ->
    StreamId = ?config(stream_id, Config),
    seed_two_fragments(Config),
    append_in_new_segment(Config, 2, 6),
    delete_segment(Config, 0),

    Writer = start_writer(Config, #{epoch => 2}, #{fragment_target_size => 700}),
    ?awaitMatch(
        {#manifest{next_offset = 6, epochs = [{1, 5}]}, 2},
        rabbitmq_stream_s3_manifest_replica:get_manifest_and_epoch(StreamId),
        5000
    ),
    ?assertEqual([0, 3], list_fragment_offsets(Config)),
    [
        begin
            osiris_writer:write(Writer, binary:copy(<<"n">>, 300)),
            flush_writer(Writer)
        end
     || _ <- lists:seq(1, 3)
    ],
    await_offset(Config, 10),
    ?assertMatch(
        #manifest{first_offset = 0, next_offset = 10, epochs = [{1, 5}, {2, 9}]},
        rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId)
    ),
    ?assertMatch([0, 3, 6 | _], list_fragment_offsets(Config)).

%% A truncation whose prefix copy fails is retried, and each retry counts as a
%% resolution failure, so a stream stuck in reconciliation can be alerted on.
reconciliation_counts_a_failed_truncation(Config) ->
    StreamId = ?config(stream_id, Config),
    seed_two_fragments(Config),
    truncate_local_log(Config, {1, 4}),
    ok = application:set_env(
        rabbitmq_stream_s3, rabbitmq_stream_s3_api, rabbitmq_stream_s3_api_fault
    ),
    ok = rabbitmq_stream_s3_api_fault:setup(),
    ok = rabbitmq_stream_s3_api_fault:fail_next(put, <<".fragment">>, timeout),

    _ = start_writer(Config, #{epoch => 2}, #{fragment_target_size => 700}),
    ?awaitMatch(
        {#manifest{next_offset = 5, epochs = [{1, 4}]}, 2},
        rabbitmq_stream_s3_manifest_replica:get_manifest_and_epoch(StreamId),
        10000
    ),
    ?assertEqual(1, stream_counter(Config, manifest_resolution_failures)).

%% The new writer lost its whole log, so the manifest shares no chunk with it.
%% The manifest is discarded, its objects are deleted, and tiering restarts from
%% the new log's first offset.
reconciliation_resets_without_a_common_chunk(Config) ->
    StreamId = ?config(stream_id, Config),
    seed_two_fragments(Config),
    WriterCfg = ?config(writer_cfg, Config),
    ok = file:del_dir_r(filename:join(?config(osiris_dir, Config), maps:get(name, WriterCfg))),

    Writer = start_writer(Config, #{epoch => 2}, #{fragment_target_size => 700}),
    ?awaitMatch(
        {#manifest{first_offset = 0, next_offset = 0, epochs = []}, 2},
        rabbitmq_stream_s3_manifest_replica:get_manifest_and_epoch(StreamId),
        5000
    ),
    ?awaitMatch([], list_fragment_offsets(Config), 5000),
    [
        begin
            osiris_writer:write(Writer, binary:copy(<<"n">>, 300)),
            flush_writer(Writer)
        end
     || _ <- lists:seq(1, 3)
    ],
    await_offset(Config, 3),
    ?assertMatch(
        #manifest{first_offset = 0, next_offset = 3, epochs = [{2, 2}]},
        rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId)
    ),
    ?assertEqual([0], list_fragment_offsets(Config)).

fragment_files(Config, Offset) ->
    Pattern = filename:join([
        ?config(remote_dir, Config),
        "rabbitmq",
        "stream",
        binary_to_list(?config(stream_id, Config)),
        "data",
        "*.fragment"
    ]),
    [
        F
     || F <- filelib:wildcard(Pattern),
        rabbitmq_stream_s3:fragment_key_offset(list_to_binary(F)) =:= Offset
    ].

%% Write a one-record chunk to the stopped writer's log, in a new segment after
%% the last one, which holds `SegmentChunks' chunks.
append_in_new_segment(Config, Epoch, SegmentChunks) ->
    WriterCfg = ?config(writer_cfg, Config),
    Dir = filename:join(?config(osiris_dir, Config), maps:get(name, WriterCfg)),
    %% A segment rolls before a write once it holds this many chunks.
    ok = application:set_env(osiris, max_segment_size_chunks, SegmentChunks),
    try
        Log = osiris_log:init(#{
            dir => Dir,
            name => maps:get(name, WriterCfg),
            epoch => Epoch,
            shared => osiris_log_shared:new(),
            readers_counter_fun => fun(_) -> ok end,
            log_hooks => undefined,
            options => #{}
        }),
        ok = osiris_log:close(osiris_log:write([<<"n">>], Log))
    after
        application:unset_env(osiris, max_segment_size_chunks)
    end.

delete_segment(Config, Offset) ->
    WriterCfg = ?config(writer_cfg, Config),
    Dir = filename:join(?config(osiris_dir, Config), maps:get(name, WriterCfg)),
    Base = filename:join(Dir, io_lib:format("~20..0B", [Offset])),
    ok = file:delete(Base ++ ".index"),
    ok = file:delete(Base ++ ".segment").

%% Cut the stopped writer's log after a chunk, as Osiris truncates a replica's
%% log to the leader's timeline.
leader_first_chunk(Config) ->
    WriterCfg = ?config(writer_cfg, Config),
    Dir = filename:join(?config(osiris_dir, Config), maps:get(name, WriterCfg)),
    {{First, _Last}, _Epochs} = osiris_log:overview(Dir),
    First.

truncate_local_log(Config, {Epoch, ChunkId}) ->
    WriterCfg = ?config(writer_cfg, Config),
    Dir = filename:join(?config(osiris_dir, Config), maps:get(name, WriterCfg)),
    Log = osiris_log:init_acceptor({0, ChunkId}, [{Epoch, ChunkId}], #{
        dir => Dir,
        name => maps:get(name, WriterCfg),
        epoch => Epoch,
        shared => osiris_log_shared:new(),
        readers_counter_fun => fun(_) -> ok end,
        %% Without the plugin's hooks: this is not a member starting.
        log_hooks => undefined,
        options => #{}
    }),
    ok = osiris_log:close(Log).

reconcile_reattaches_orphaned_writer(Config) ->
    %% The writer-restart race (and a parked reader) leaves a live writer with no
    %% replica reader and nothing to start one. Periodic reconciliation must
    %% re-attach a reader, and must not disturb an already-attached one.
    StreamId = ?config(stream_id, Config),
    _Writer = start_writer(Config, #{}),
    Pid1 = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(Pid1)),

    %% Orphan the writer: stop its reader while the writer stays alive.
    ok = rabbitmq_stream_s3_replica_reader_sup:stop_child(Pid1),
    ?awaitMatch(
        undefined,
        rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
        1000
    ),

    %% Reconciliation re-attaches a fresh reader to the still-live writer.
    ok = rabbitmq_stream_s3_hooks:reconcile(),
    Pid2 = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(Pid2)),
    ?assertNotEqual(Pid1, Pid2),

    %% Idempotent: a second tick leaves the healthy reader untouched.
    ok = rabbitmq_stream_s3_hooks:reconcile(),
    ?assertEqual(Pid2, rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})).

reconcile_reseeds_writer_cache_after_restart(Config) ->
    %% On the writer node the manifest cache is filled by each persist. If the
    %% node's manifest_replica restarts and the stream is then idle (no further
    %% persist), the cache stays empty and consumers on this node fail closed
    %% on it (retrying) instead of resolving the manifest this writer already
    %% knows. Writer-side reconciliation must re-seed the local cache from the
    %% reader's manifest.
    StreamId = ?config(stream_id, Config),
    Cache = rabbitmq_stream_s3_manifest_replica,
    Writer = start_writer(Config, #{fragment_target_size => 1000}),
    Record = binary:copy(<<"R">>, 300),
    [osiris:write(Writer, undefined, I, Record) || I <- lists:seq(1, 50)],
    %% Await the full offset so the persist pipeline is quiesced: an in-flight
    %% persist would otherwise re-seed the cache right after we clear it and the
    %% stream would not be genuinely idle.
    ok = await_offset(Config, 50),
    %% The writer node's local cache holds the stream's manifest.
    ?awaitMatch(M when M =/= undefined, Cache:get_manifest(StreamId), 2000),

    %% Restart the manifest_replica: the owned-ETS cache is lost. The stream is
    %% idle, so no persist refills it.
    OldPid = whereis(Cache),
    true = exit(OldPid, kill),
    ?awaitMatch(P when is_pid(P) andalso P =/= OldPid, whereis(Cache), 2000),
    ?assertEqual(undefined, Cache:get_manifest(StreamId)),

    %% Writer-side reconcile re-seeds the local cache from the reader's manifest.
    ?awaitMatch(
        M when M =/= undefined,
        begin
            ok = rabbitmq_stream_s3_hooks:reconcile(),
            Cache:get_manifest(StreamId)
        end,
        5000
    ).

stream_deletion_cleans_remote_tier(Config) ->
    StreamId = ?config(stream_id, Config),
    WriterCfg = ?config(writer_cfg, Config),

    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    Writer = start_writer(Config, #{}, #{fragment_target_size => 500}),
    flush_writer(Writer),
    await_offset(Config, NextOffset),
    ?assert(length(list_fragment_offsets(Config)) > 0),

    %% Stop the writer (cascades to replica reader).
    osiris_writer:stop(WriterCfg),

    %% Delete remote tier objects.
    ok = rabbitmq_stream_s3_lister:delete_stream(StreamId),
    ?awaitMatch([], list_fragment_offsets(Config), 1000),

    %% Delete local tier.
    Dir = filename:join(
        application:get_env(osiris, data_dir, "/tmp/osiris"),
        maps:get(name, WriterCfg)
    ),
    osiris_log:delete_directory(WriterCfg),
    ?assertNot(filelib:is_dir(Dir)).

stream_deletion_during_active_upload(Config) ->
    StreamId = ?config(stream_id, Config),
    WriterCfg = ?config(writer_cfg, Config),

    %% Use a large fragment target so the replica reader accumulates data
    %% but hasn't finished uploading when we kill the writer.
    Writer = start_writer(Config, #{}, #{fragment_target_size => 100_000}),

    %% Write enough data to trigger at least one fragment cut and have
    %% the governor task in flight.
    Record = binary:copy(<<"D">>, 500),
    lists:foreach(
        fun(_) ->
            osiris_writer:write(Writer, Record),
            flush_writer(Writer)
        end,
        lists:seq(1, 300)
    ),

    %% Verify the replica reader is alive and has work in progress.
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(ReaderPid)),
    ReaderMon = monitor(process, ReaderPid),

    %% Stop the writer while uploads may be in flight.
    ok = osiris_writer:stop(WriterCfg),

    %% The replica reader should terminate cleanly (normal exit).
    receive
        {'DOWN', ReaderMon, process, ReaderPid, Reason} ->
            ?assertEqual(normal, Reason)
    after 5000 ->
        ct:fail("replica reader did not stop after writer down")
    end,

    %% Registry is cleaned up.
    ?assertEqual(undefined, rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})).

persist_not_found_stops_reader(Config) ->
    %% When the stream's Khepri metadata node is deleted (as the keep-while
    %% condition does when the queue is removed), an in-flight persist's db:put
    %% returns not_found. For an established stream (expected revision > 0) the
    %% reader must stop cleanly rather than retry forever or resurrect the
    %% deleted stream.
    StreamId = ?config(stream_id, Config),
    Writer = start_writer(Config, #{}, #{fragment_target_size => 500}),
    Record = binary:copy(<<"D">>, 600),
    %% First persist: establishes the metadata node at a revision > 0.
    osiris_writer:write(Writer, Record),
    flush_writer(Writer),
    await_offset(Config, 1),
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(ReaderPid)),
    ?assertMatch({ok, #{revision := R}} when R > 0, rabbitmq_stream_s3_db:get(StreamId)),
    %% Delete the metadata node out from under the reader.
    ok = khepri:delete(
        rabbitmq_metadata, ?RABBITMQ_KHEPRI_ROOT_PATH([rabbitmq_stream_s3, StreamId])
    ),
    ?awaitMatch({error, not_found}, rabbitmq_stream_s3_db:get(StreamId), 1000),
    ReaderMon = monitor(process, ReaderPid),
    %% Force another persist. db:put now hits the deleted node -> not_found.
    lists:foreach(
        fun(_) ->
            osiris_writer:write(Writer, Record),
            flush_writer(Writer)
        end,
        lists:seq(1, 5)
    ),
    receive
        {'DOWN', ReaderMon, process, ReaderPid, Reason} ->
            ?assertEqual(normal, Reason)
    after 5000 ->
        ct:fail("reader did not stop after a not_found persist")
    end,
    ?assertEqual(undefined, rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})).

in_flight_uploads_cancelled_on_stream_deletion(Config) ->
    %% Issue #342: fragment uploads already submitted to the governor when a
    %% stream is deleted must be cancelled immediately, not left running to
    %% completion and wasting upload-pool capacity for a stream that no
    %% longer exists.
    StreamId = ?config(stream_id, Config),
    ok = application:set_env(
        rabbitmq_stream_s3, rabbitmq_stream_s3_api, rabbitmq_stream_s3_api_fault
    ),
    ok = rabbitmq_stream_s3_api_fault:setup(),

    Writer = start_writer(Config, #{}, #{fragment_target_size => 500}),
    Record = binary:copy(<<"D">>, 600),
    Write = fun() ->
        osiris_writer:write(Writer, Record),
        flush_writer(Writer)
    end,

    %% First write: establishes the metadata node at a revision > 0, same as
    %% persist_not_found_stops_reader. Its upload is not blocked.
    Write(),
    await_offset(Config, 1),
    ?assertMatch({ok, #{revision := R}} when R > 0, rabbitmq_stream_s3_db:get(StreamId)),

    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),

    %% Delete the metadata node out from under the reader.
    ok = khepri:delete(
        rabbitmq_metadata, ?RABBITMQ_KHEPRI_ROOT_PATH([rabbitmq_stream_s3, StreamId])
    ),
    ?awaitMatch({error, not_found}, rabbitmq_stream_s3_db:get(StreamId), 1000),

    %% Park a "trigger" fragment upload, held at stream_put like the two
    %% below, but not released yet. Draining is strictly FIFO (a later
    %% fragment can never apply to the manifest ahead of an earlier one still
    %% in flight - see transfer_failed/3's issue #206 invariant), so this
    %% must be the *first* of the three parked uploads: once released it
    %% drains ahead of the other two, which is what triggers the persist that
    %% fails with not_found and cancels them. Holding it (instead of letting
    %% it complete immediately) avoids racing its completion against arming
    %% the blocks for the writes below.
    RefTrigger = rabbitmq_stream_s3_api_fault:block_once(stream_put, StreamId),
    Write(),
    TaskPidTrigger = rabbitmq_stream_s3_api_fault:await_blocked(RefTrigger, 10_000),

    %% Now park two more fragment uploads in flight, one at a time
    %% (block_once is one-shot; awaiting each before arming the next keeps
    %% this deterministic, as in upload_path_recovers_from_trimmed_segment).
    %% Nothing else is running at this point (the trigger is parked), so
    %% there is no task left to race for these blocks.
    Ref1 = rabbitmq_stream_s3_api_fault:block_once(stream_put, StreamId),
    Write(),
    TaskPid1 = rabbitmq_stream_s3_api_fault:await_blocked(Ref1, 10_000),

    Ref2 = rabbitmq_stream_s3_api_fault:block_once(stream_put, StreamId),
    Write(),
    TaskPid2 = rabbitmq_stream_s3_api_fault:await_blocked(Ref2, 10_000),

    Mon1 = monitor(process, TaskPid1),
    Mon2 = monitor(process, TaskPid2),
    ReaderMon = monitor(process, ReaderPid),

    %% Release the trigger: it completes, drains first (it's ahead of the
    %% other two in submission order), and its persist fails with not_found,
    %% cancelling the two uploads still parked above.
    ok = rabbitmq_stream_s3_api_fault:release(TaskPidTrigger, RefTrigger),

    %% Both blocked uploads must be killed promptly: nothing would otherwise
    %% ever release them, since they're parked in the fault backend forever.
    %% The not_found persist triggered by releasing the trigger above fires
    %% the core's stop effect asynchronously, so this may take a moment.
    receive
        {'DOWN', Mon1, process, TaskPid1, Reason1} -> ?assertEqual(killed, Reason1)
    after 5000 -> ct:fail("upload task 1 was not cancelled")
    end,
    receive
        {'DOWN', Mon2, process, TaskPid2, Reason2} -> ?assertEqual(killed, Reason2)
    after 5000 -> ct:fail("upload task 2 was not cancelled")
    end,
    receive
        {'DOWN', ReaderMon, process, ReaderPid, Reason} -> ?assertEqual(normal, Reason)
    after 5000 -> ct:fail("reader did not stop")
    end,

    ?awaitMatch(
        0,
        maps:get(
            governor_tasks_in_flight,
            seshat:counters(rabbitmq_stream_s3, rabbitmq_stream_s3_governor)
        ),
        2000
    ).

discover_attaches_to_existing_writer(Config) ->
    StreamId = ?config(stream_id, Config),

    %% Set a small fragment target and commit threshold in app env so the
    %% discovered replica reader uses them (discovery doesn't have access to
    %% per-stream remote_config).
    application:set_env(rabbitmq_stream_s3, fragment_target_size, 500),
    application:set_env(rabbitmq_stream_s3, persist_threshold, 1),

    %% Seed two segments, each with a chunk exceeding the fragment target.
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    Writer = start_writer(Config, #{}, #{fragment_target_size => 500}),
    flush_writer(Writer),
    ok = await_offset(Config, NextOffset),
    ?assert(length(list_fragment_offsets(Config)) >= 1),

    %% Kill the replica reader (simulates plugin disable).
    Pid1 = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(Pid1)),
    rabbitmq_stream_s3_replica_reader_sup:stop_child(Pid1),
    ?awaitMatch(
        undefined,
        rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
        1000
    ),

    %% Discovery re-attaches.
    ok = rabbitmq_stream_s3_hooks:discover(),
    Pid2 = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(Pid2)),
    ?assertNotEqual(Pid1, Pid2),

    %% Write more data via the writer (enough to exceed fragment target).
    Record = binary:copy(<<"D">>, 600),
    osiris_writer:write(Writer, Record),
    flush_writer(Writer),
    ok = await_offset(Config, NextOffset + 1),

    %% Remote + local tiers cover the full range from offset 0.
    {0, FinalOffset} = get_range(Config),
    ?assert(FinalOffset >= NextOffset + 1).

remote_retention_deletes_fragments(Config) ->
    %% 3 segments, each producing a fragment (600 bytes > 500 target).
    %% Total remote size: 1800 bytes. max_bytes = 1000 should delete 2.
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    _Writer = start_writer(
        Config,
        #{retention => [{max_bytes, 1000}]},
        #{fragment_target_size => 500}
    ),
    await_offset(Config, NextOffset),

    %% Remote retention should have deleted the first two fragments.
    %% Only the last fragment (offset 10) should remain.
    ?awaitMatch(
        [10],
        list_fragment_offsets(Config),
        2000
    ),

    %% Manifest reflects the deletion (after the retention persist completes).
    ?awaitMatch({10, NextOffset}, get_range(Config), 2000).

remote_retention_on_update(Config) ->
    %% Updating retention on a running writer triggers remote retention
    %% evaluation without requiring new writes.
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    Writer = start_writer(Config, #{}, #{fragment_target_size => 500}),
    flush_writer(Writer),
    await_offset(Config, NextOffset),

    %% All 3 fragments exist.
    ?assertEqual([0, 5, 10], list_fragment_offsets(Config)),

    %% Update retention. No new writes needed.
    osiris:update_retention(Writer, [{max_bytes, 700}]),

    %% Retention is kicked off without needing to write extra documents.
    ?awaitMatch([10], list_fragment_offsets(Config), 5000),
    ?awaitMatch({10, NextOffset}, get_range(Config), 2000).

remote_retention_survives_multiple_persist_cycles(Config) ->
    %% Exercises the scenario where multiple persist_complete cycles fire
    %% before the retention edit is persisted. With persist_threshold=1,
    %% every fragment triggers a persist. Retention must not produce
    %% duplicate edits (which would crash the replica reader).
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    _Writer = start_writer(
        Config,
        #{retention => [{max_bytes, 1000}]},
        #{fragment_target_size => 500, persist_threshold => 1}
    ),
    await_offset(Config, NextOffset),

    %% Remote retention should delete fragments until <= 1000 bytes remain.
    %% Each fragment is ~600 bytes, so only the last one should survive.
    ?awaitMatch(
        [20],
        list_fragment_offsets(Config),
        2000
    ),

    %% The replica reader must still be alive (no crash from duplicate edits).
    %% get_range advancing proves the retention persist completed successfully.
    ?awaitMatch({20, NextOffset}, get_range(Config), 2000).

%% Retention runs at every persist while the stream is written to, so retention
%% edits land while persists are in flight and in the same batch of effects as
%% a persist's completion. Every object the committed root references must be
%% in the remote tier throughout: retention deletes an object only once a commit
%% includes its removal.
remote_retention_never_deletes_a_committed_object(Config) ->
    StreamId = ?config(stream_id, Config),
    %% Slow root uploads keep each persist in flight long enough for the
    %% checks to see the committed root between commits.
    ok = application:set_env(
        rabbitmq_stream_s3, rabbitmq_stream_s3_api, rabbitmq_stream_s3_api_fault
    ),
    ok = rabbitmq_stream_s3_api_fault:setup(),
    ok = rabbitmq_stream_s3_api_fault:delay(put, <<"/metadata/root.">>, 200),
    Writer = start_writer(
        Config,
        #{retention => [{max_bytes, 1500}]},
        #{fragment_target_size => 500, persist_threshold => 1}
    ),
    Self = self(),
    Producer = spawn_link(fun() -> produce(Writer, Self) end),
    Results = verify_until(StreamId, erlang:monotonic_time(millisecond) + 3000, []),
    Producer ! stop,
    receive
        {produced, N} -> ?assert(N > 50)
    end,
    Lost = [R || {ok, #{missing := [_ | _]}} = R <- Results],
    ?assertEqual([], Lost),
    ?assert(length([ok || {ok, _} <- Results]) > 5).

produce(Writer, Parent) ->
    produce(Writer, Parent, 0).

produce(Writer, Parent, N) ->
    receive
        stop -> Parent ! {produced, N}
    after 0 ->
        ok = osiris_writer:write(Writer, binary:copy(<<"R">>, 300)),
        flush_writer(Writer),
        timer:sleep(5),
        produce(Writer, Parent, N + 1)
    end.

verify_until(StreamId, Deadline, Acc) ->
    case erlang:monotonic_time(millisecond) > Deadline of
        true ->
            Acc;
        false ->
            verify_until(StreamId, Deadline, [rabbitmq_stream_s3_verify:verify_for(StreamId) | Acc])
    end.

uploads_rebalance_into_group(Config) ->
    %% 5 segments, each producing a fragment (600 bytes > 500 target).
    %% Rebalance threshold = 4, so after 4 fragments the oldest 4 are
    %% factored into a group. Final manifest: 1 group + 1 fragment.
    %% A consumer reading from offset 0 must traverse the group.
    StreamId = ?config(stream_id, Config),
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    _Writer = start_writer(
        Config, #{}, #{fragment_target_size => 500, rebalance_threshold => 4}
    ),
    await_offset(Config, NextOffset),

    %% Verify a group object exists in the remote tier.
    Dir = ?config(remote_dir, Config),
    MetadataDir = filename:join([Dir, <<"rabbitmq/stream">>, StreamId, <<"metadata">>]),
    {ok, Files} = file:list_dir(MetadataDir),
    GroupFiles = [F || F <- Files, lists:suffix(".group", F)],
    ?assert(length(GroupFiles) >= 1, "Expected at least one group object"),

    %% Read from offset 0 through the group and verify all records are readable.
    Manifest = rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId),
    GetGroupFun = rabbitmq_stream_s3_group_store:get_group_fun(StreamId),
    %% The iterator should be able to walk all fragments (descending into the group).
    AllRefs = rabbitmq_stream_s3_fragment_iterator:all_refs(Manifest, GetGroupFun),
    FragRefs = [R || #fragment_ref{} = R <- AllRefs],
    ?assertEqual(5, length(FragRefs)),

    %% Range covers all data.
    {0, NextOffset} = get_range(Config).

remote_retention_deletes_within_group(Config) ->
    %% 6 segments, each producing a fragment (600 bytes > 500 target).
    %% Rebalance threshold = 4: first 4 fragments factored into a group.
    %% Total remote size: 6 * 600 = 3600 bytes. max_bytes = 1500 should
    %% delete fragments within the group until total_size <= 1500.
    %% That means deleting 4 fragments (removing 2400 bytes: 3600-2400=1200 <= 1500).
    %% Wait, 3600 - 600*4 = 0... let me recalculate.
    %% Actually: delete until total <= max_bytes. 3600 > 1500, remove 600 -> 3000 > 1500,
    %% remove 600 -> 2400 > 1500, remove 600 -> 1800 > 1500, remove 600 -> 1200 <= 1500.
    %% So 4 fragments deleted. The group had 4 fragments, all deleted.
    %% The group entry should be removed. 2 fragment entries remain.
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    StreamId = ?config(stream_id, Config),
    _Writer = start_writer(
        Config,
        #{retention => [{max_bytes, 1500}]},
        #{fragment_target_size => 500, rebalance_threshold => 4}
    ),
    await_offset(Config, NextOffset),

    %% Remote retention should delete the 4 fragments in the group
    %% (entire group consumed) leaving only the last 2 fragments.
    ?awaitMatch(
        [20, 25],
        list_fragment_offsets(Config),
        2000
    ),

    %% The group object should be deleted.
    Dir = ?config(remote_dir, Config),
    MetadataDir = filename:join([Dir, <<"rabbitmq/stream">>, StreamId, <<"metadata">>]),
    ?awaitMatch(
        [],
        begin
            {ok, Files} = file:list_dir(MetadataDir),
            [F || F <- Files, lists:suffix(".group", F)]
        end,
        2000
    ),

    %% Range reflects the deletion.
    {FirstOffset, NextOffset} = get_range(Config),
    ?assertEqual(20, FirstOffset).

remote_retention_deletes_all_fragments(Config) ->
    %% 4 segments, each producing a fragment (600 bytes > 500 target).
    %% Rebalance threshold = 4: all 4 fragments factored into a group.
    %% The root then has exactly 1 group entry and 0 trailing fragments.
    %% max_bytes = 1 forces retention to delete all fragments in the group,
    %% removing the group entry and leaving the manifest empty.
    %% The system must handle this gracefully: no crash, range becomes empty,
    %% and the replica reader continues operating.
    StreamId = ?config(stream_id, Config),
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    _Writer = start_writer(
        Config,
        #{retention => [{max_bytes, 1}]},
        #{fragment_target_size => 500, rebalance_threshold => 4}
    ),
    await_offset(Config, NextOffset),

    %% Remote retention should delete all fragments and the group.
    %% The range becomes empty (no remote data).
    ?awaitMatch(empty, get_range(Config), 2000),

    %% No fragment objects remain.
    ?awaitMatch([], list_fragment_offsets(Config), 2000),

    %% The replica reader is still alive.
    ?assert(is_pid(rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}))).

old_manifest_roots_deleted(Config) ->
    StreamId = ?config(stream_id, Config),

    %% 3 segments, each producing a fragment (600 bytes > 500 target).
    %% persist_threshold=1 means each fragment triggers a persist, producing
    %% 3 manifest root objects. Only the latest should survive.
    #{next_offset := NextOffset} = seed_log(Config, [
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]},
        {segment, [{chunk, #{records => 5, size => 600}}]}
    ]),
    _Writer = start_writer(Config, #{}, #{fragment_target_size => 500}),
    await_offset(Config, NextOffset),

    %% The reaper deletes old manifest roots asynchronously.
    Dir = ?config(remote_dir, Config),
    MetadataDir = filename:join([Dir, <<"rabbitmq/stream">>, StreamId, <<"metadata">>]),
    ?awaitMatch(
        [_],
        begin
            {ok, Files} = file:list_dir(MetadataDir),
            [F || F <- Files, lists:suffix(".manifest", F)]
        end,
        2000
    ).

%% With a grace period, old roots and the group objects retention dropped are
%% kept, and each root names the root it replaced. Once the grace period has
%% passed and a commit records it, the roots are deleted and the groups below
%% the new bound reclaimed. With the grace period back at zero, the history is
%% dropped and only the current root remains.
manifest_history_keeps_roots_and_groups(Config) ->
    ok = application:set_env(rabbitmq_stream_s3, manifest_history_grace_period_ms, 3_600_000),
    ok = application:set_env(rabbitmq_stream_s3, manifest_history_reap_interval_ms, 100),
    try
        #{next_offset := NextOffset} = seed_log(
            Config, [{segment, [{chunk, #{records => 5, size => 600}}]} || _ <- lists:seq(1, 6)]
        ),
        Writer = start_writer(
            Config,
            #{retention => [{max_bytes, 1500}]},
            #{fragment_target_size => 500, rebalance_threshold => 4}
        ),
        await_offset(Config, NextOffset),
        ?awaitMatch([20, 25], list_fragment_offsets(Config), 2000),
        %% Retention dropped the group, and the group object is kept.
        ?assertMatch([_], metadata_files(Config, ".group")),
        Roots = root_metas(Config),
        ?assert(length(Roots) >= 2),
        [{FirstRef, #root_meta{parent = undefined}} | _] = Roots,
        ?assert(
            lists:all(
                fun({{Parent, _}, {_, #root_meta{parent = P}}}) -> P =:= Parent end,
                lists:zip(lists:droplast(Roots), tl(Roots))
            )
        ),
        {LastRef, _} = lists:last(Roots),
        #manifest{history = #manifest_history{oldest = FirstRef}, ref = LastRef} =
            rabbitmq_stream_s3_manifest_replica:get_manifest(?config(stream_id, Config)),

        %% The CLI's reads: the history lists the kept roots in commit order,
        %% all committed, and the inspection and diff read them back.
        StreamId0 = ?config(stream_id, Config),
        {ok, Listed} = rabbitmq_stream_s3_history_cli:history_for(StreamId0, 100),
        ?assertEqual(
            [R#manifest_ref.revision || {R, _} <- Roots], [maps:get(revision, L) || L <- Listed]
        ),
        ?assert(lists:all(fun(L) -> maps:get(committed, L) end, Listed)),
        #manifest_ref{revision = FirstRev} = FirstRef,
        #manifest_ref{revision = LastRev} = LastRef,
        {ok, #{revision := FirstRev, entries := FirstEntries}} =
            rabbitmq_stream_s3_history_cli:inspect_for(StreamId0, {revision, FirstRev}),
        {ok, #{revision := LastRev, committed := true}} =
            rabbitmq_stream_s3_history_cli:inspect_for(StreamId0, current),
        {_, #root_meta{committed_at = FirstAt}} = hd(Roots),
        {ok, #{revision := FirstRev}} =
            rabbitmq_stream_s3_history_cli:inspect_for(StreamId0, {at, FirstAt}),
        {ok, #{removed := Removed, added := Added}} =
            rabbitmq_stream_s3_history_cli:diff_for(StreamId0, FirstRev, LastRev),
        ?assert(Removed =/= [] orelse Added =/= []),
        ?assert(lists:all(fun(E) -> lists:member(E, FirstEntries) end, Removed)),

        %% A grace period of 1 ms: the roots expire and the next commit raises
        %% the bound past the group.
        ok = application:set_env(rabbitmq_stream_s3, manifest_history_grace_period_ms, 1),
        ok = write_until(Writer, fun() -> metadata_files(Config, ".group") =:= [] end),
        ?assert(length(root_metas(Config)) < length(Roots) + 10),

        %% No grace period: the history is dropped and one root remains.
        ok = application:set_env(rabbitmq_stream_s3, manifest_history_grace_period_ms, 0),
        StreamId = ?config(stream_id, Config),
        ok = write_until(Writer, fun() ->
            #manifest{history = H} = rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId),
            H =:= undefined
        end),
        ?awaitMatch([_], root_metas(Config), 2000)
    after
        application:unset_env(rabbitmq_stream_s3, manifest_history_grace_period_ms),
        application:unset_env(rabbitmq_stream_s3, manifest_history_reap_interval_ms)
    end.

metadata_files(Config, Suffix) ->
    Dir = ?config(remote_dir, Config),
    MetadataDir = filename:join([
        Dir, <<"rabbitmq/stream">>, ?config(stream_id, Config), <<"metadata">>
    ]),
    {ok, Files} = file:list_dir(MetadataDir),
    lists:sort([F || F <- Files, lists:suffix(Suffix, F)]).

%% The stream's roots in key order, which is commit order, with their metadata.
root_metas(Config) ->
    [
        begin
            {ok, Ref} = rabbitmq_stream_s3:parse_root_filename(list_to_binary(F)),
            Key = rabbitmq_stream_s3:manifest_key(?config(stream_id, Config), Ref),
            {ok, Data} = rabbitmq_stream_s3_api:get(Key),
            {ok, Meta, _History} = rabbitmq_stream_s3_manifest:parse_root_meta(Data),
            {Ref, Meta}
        end
     || F <- metadata_files(Config, ".manifest")
    ].

%% Publish one record at a time, letting the root reaper run in between, until
%% Done holds.
write_until(Writer, Done) ->
    write_until(Writer, Done, 50).

write_until(_Writer, _Done, 0) ->
    {error, timeout};
write_until(Writer, Done, N) ->
    case Done() of
        true ->
            ok;
        false ->
            osiris_writer:write(Writer, binary:copy(<<"x">>, 600)),
            flush_writer(Writer),
            timer:sleep(300),
            write_until(Writer, Done, N - 1)
    end.

attach_to_stream_with_prior_retention(Config) ->
    %% Simulates enabling the plugin on a stream that has already undergone
    %% local retention. Start a writer without hooks, write enough to trigger
    %% retention, then restart with hooks enabled.
    WriterCfg0 = ?config(writer_cfg, Config),

    %% Phase 1: writer without plugin hooks, small segments, tight retention.
    WriterCfg1 = maps:merge(WriterCfg0, #{
        max_segment_size_bytes => 500,
        retention => [{max_bytes, 1000}],
        log_hooks => undefined
    }),
    {ok, Writer1} = osiris_writer:start(WriterCfg1),
    Record = binary:copy(<<"R">>, 300),
    lists:foreach(
        fun(_) ->
            osiris_writer:write(Writer1, Record),
            flush_writer(Writer1)
        end,
        lists:seq(1, 20)
    ),
    %% Wait for retention to delete old segments.
    ?awaitMatch(
        [First | _] when First > 0,
        list_segment_offsets(Config),
        1000
    ),
    ok = osiris_writer:stop(WriterCfg1),
    %% Barrier: wait for the osiris_retention process to finish all pending
    %% evaluations. Retention is a cast to a separate gen_batch_server; the
    %% writer may have sent retention evals that are still in flight. Without
    %% this barrier, restarting the writer can race with retention deleting
    %% segment files mid-init.
    ok = gen_batch_server:call(osiris_retention, barrier, 5000),

    %% Phase 2: restart with plugin hooks. The replica reader discovers the
    %% log starts at a non-zero offset and uploads from there.
    _Writer2 = start_writer(
        Config,
        #{max_segment_size_bytes => 500},
        #{fragment_target_size => 500}
    ),
    %% await_offset(20) ensures the replica reader has uploaded ALL remaining
    %% data (20 records were written in phase 1).
    await_offset(Config, 20),

    %% The manifest's first_offset must be > 0, proving the plugin started
    %% at the local log's non-zero first offset rather than offset 0.
    {FirstOffset, NextOffset} = get_range(Config),
    ?assert(FirstOffset > 0),
    ?assertEqual(20, NextOffset).

stale_retention_result_is_ignored(Config) ->
    %% A retention result whose token does not match the in-flight task (for
    %% example one the retention timeout already killed, whose message was
    %% queued before the kill) must be ignored, not routed to the apply path.
    %% Inject one with a fresh, unknown token and a payload that would crash the
    %% reader if it reached the edit-apply handler ({not_an_edit, []} would be
    %% taken as an {Edit, Refs} result), then confirm the reader is unaffected.
    StreamId = ?config(stream_id, Config),
    _ = start_writer(Config, #{}),
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(ReaderPid)),
    ReaderPid ! {retention_result, make_ref(), {not_an_edit, []}},
    %% A synchronous call doubles as a barrier: it only returns once the info
    %% message above has been handled. The reader must still be the same live
    %% process (no crash, no supervised restart).
    _ = rabbitmq_stream_s3_replica_reader:evaluate_remote_retention(StreamId),
    ?assert(is_process_alive(ReaderPid)),
    ?assertEqual(ReaderPid, rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})).

stale_persist_result_is_ignored(Config) ->
    %% A persist result arriving when no persist is in flight (persist_mon
    %% cleared by reset_for_recovery, the task killed, but its result message
    %% already queued) must be ignored. Before the guard, the handler matched
    %% with persist_mon = undefined and crashed on demonitor(undefined, _);
    %% reaching persist_complete on a core with no in-flight persist would also
    %% crash. The reader is idle here, so persist_mon is undefined.
    StreamId = ?config(stream_id, Config),
    _ = start_writer(Config, #{}),
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(ReaderPid)),
    ReaderPid ! {persist_result, {ok, 999999}},
    %% A synchronous call doubles as a barrier: it returns only once the info
    %% message above has been handled.
    _ = rabbitmq_stream_s3_replica_reader:status(StreamId),
    ?assert(is_process_alive(ReaderPid)),
    ?assertEqual(ReaderPid, rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})).

stale_group_upload_result_is_ignored(Config) ->
    %% A group upload result arriving when no rebalance is in flight (group_mon
    %% cleared by reset_for_recovery) must be ignored. Before the guard, the
    %% handler matched with group_mon = undefined and crashed on
    %% demonitor(undefined, _); group_upload_complete on a core with no pending
    %% rebalance would also crash. The reader is idle here, so group_mon is
    %% undefined.
    StreamId = ?config(stream_id, Config),
    _ = start_writer(Config, #{}),
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ?assert(is_pid(ReaderPid)),
    ReaderPid ! {group_upload_result, {ok, <<"stale-uid">>}},
    _ = rabbitmq_stream_s3_replica_reader:status(StreamId),
    ?assert(is_process_alive(ReaderPid)),
    ?assertEqual(ReaderPid, rabbitmq_stream_s3_registry:whereis_name({StreamId, node()})).

replication_happy_path(Config) ->
    StreamId = ?config(stream_id, Config),
    ReplicaNode = ?config(replica_node, Config),

    {Writer, _ReplicaPids} = start_cluster(
        Config, [ReplicaNode], #{max_segment_size_bytes => 500}, #{fragment_target_size => 1000}
    ),

    %% Write enough to exceed fragment target (1000 bytes).
    Record = binary:copy(<<"R">>, 300),
    [osiris:write(Writer, undefined, I, Record) || I <- lists:seq(1, 10)],

    %% Wait for commit (proves replication pipeline works).
    receive
        {osiris_written, _, _, _} -> ok
    after 1000 ->
        ct:fail(replication_pipeline_not_ready)
    end,

    %% Wait for upload on the writer node.
    ok = await_offset(StreamId, 5),

    %% Replica's manifest cache reflects the upload (broadcast arrived).
    ?awaitMatch(
        {_, NextOffset} when NextOffset > 0,
        get_range(Config, ReplicaNode),
        1000
    ),

    %% Replica has reclaimed uploaded segments (only current segment remains).
    ?awaitMatch([_], list_segment_offsets(Config, ReplicaNode), 1000).

uploads_only_committed_chunks(Config) ->
    %% With one replica, the commit offset needs both nodes. Suspending the
    %% replica stops commits while the writer keeps appending, so the reader
    %% must not drain the uncommitted chunks.
    StreamId = ?config(stream_id, Config),
    ReplicaNode = ?config(replica_node, Config),

    {Writer, [ReplicaPid]} = start_cluster(
        Config, [ReplicaNode], #{max_segment_size_bytes => 500}, #{fragment_target_size => 1000}
    ),
    Record = binary:copy(<<"R">>, 300),

    ok = osiris:write(Writer, undefined, 0, Record),
    receive
        {osiris_written, _, _, _} -> ok
    after 1000 ->
        ct:fail(replication_pipeline_not_ready)
    end,
    ?awaitMatch(D when D > 0, stream_counter(Config, bytes_drained_total), 1000),
    Drained = stream_counter(Config, bytes_drained_total),

    ok = sys:suspend(ReplicaPid),
    try
        [osiris:write(Writer, undefined, I, Record) || I <- lists:seq(1, 10)],
        flush_writer(Writer),

        %% Wake the reader as a commit notification would, then use a call as
        %% a barrier so that the drain has completed before asserting.
        Reader = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
        Reader ! {osiris_offset, StreamId, 0},
        _ = sys:get_state(Reader),
        ?assertEqual(Drained, stream_counter(Config, bytes_drained_total)),
        ?assertEqual([], list_fragment_offsets(Config))
    after
        ok = sys:resume(ReplicaPid)
    end,

    %% Once committed, the chunks are uploaded.
    ok = await_offset(StreamId, 5),
    ?assertNotEqual([], list_fragment_offsets(Config)).

replication_survives_reader_restart(Config) ->
    %% A writer-side replica reader that crashes is respawned by its supervisor
    %% at the SAME epoch (the epoch is the writer's, and the writer is
    %% untouched). The broadcast sequence number is the durable manifest
    %% revision, so the new incarnation resumes the sequence where the previous
    %% one left off and the replica keeps accepting its broadcasts. Were the
    %% sequence an in-memory counter, it would restart at zero, the replica would
    %% reject every post-restart sync and broadcast as stale, and its manifest
    %% would freeze - the bug this guards against.
    StreamId = ?config(stream_id, Config),
    ReplicaNode = ?config(replica_node, Config),

    {Writer, _ReplicaPids} = start_cluster(
        Config, [ReplicaNode], #{max_segment_size_bytes => 500}, #{fragment_target_size => 1000}
    ),

    Record = binary:copy(<<"R">>, 300),
    [osiris:write(Writer, undefined, I, Record) || I <- lists:seq(1, 10)],
    ok = await_offset(StreamId, 5),
    %% Replica caught up to the first batch.
    ?awaitMatch({_, N} when N > 0, get_range(Config, ReplicaNode), 1000),
    {_, N1} = get_range(Config, ReplicaNode),

    %% Restart the writer-side replica reader at the same epoch.
    ReaderPid = rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}),
    ok = rabbitmq_stream_s3_replica_reader_sup:stop_child(ReaderPid),
    _ = start_replica_reader(Writer, Config, #{fragment_target_size => 1000}),

    %% Write more; the restarted reader uploads and broadcasts. The replica must
    %% advance past N1 rather than freezing on stale-rejected broadcasts.
    [osiris:write(Writer, undefined, I, Record) || I <- lists:seq(11, 30)],
    ok = await_offset(StreamId, N1 + 5),
    ?awaitMatch({_, N2} when N2 > N1, get_range(Config, ReplicaNode), 3000).

%% A two-member stream uploads in epoch 1. The cluster then restarts in epoch 2
%% with a leader that lost its chunks after C, as a hard crash can lose unsynced
%% writes on a majority, and writes its own chunks after C. The remote tier
%% follows: the manifest on both nodes is cut after C and continues on the new
%% timeline, the cut objects are deleted, the replica's local log is truncated
%% by Osiris to the same point, and a consumer that had read the old timeline
%% past C is closed rather than continuing on the new one.
leader_change_truncates_the_remote_tier(Config) ->
    StreamId = ?config(stream_id, Config),
    ReplicaNode = ?config(replica_node, Config),
    WriterCfg = ?config(writer_cfg, Config),
    SegmentSize = #{max_segment_size_bytes => 1500},
    Remote = #{fragment_target_size => 700},
    Record = binary:copy(<<"R">>, 300),

    {Writer1, _} = start_cluster(Config, [ReplicaNode], SegmentSize, Remote),
    [
        begin
            ok = osiris_writer:write(Writer1, Record),
            flush_writer(Writer1)
        end
     || _ <- lists:seq(1, 13)
    ],
    %% Three chunks reach the fragment target, so chunks 0 to 11 are uploaded
    %% and chunk 12 is past the manifest. The consumer then has to refresh at
    %% the end of the manifest instead of reaching the end of the stream.
    await_offset(Config, 12),
    #manifest{next_offset = N, epochs = [{1, Last}]} =
        Manifest1 =
        rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId),
    ?awaitMatch({_, N}, get_range(Config, ReplicaNode), 5000),

    %% The leader's local log keeps the segment that holds the manifest's last
    %% chunk. Its first chunk C is in the manifest and is not the last, so the
    %% cut lands inside the manifest.
    ReaderCfg = reader_config(Writer1, Config),
    #{shared := Shared} = ReaderCfg,
    ?awaitMatch(F when F > 0, osiris_log_shared:first_chunk_id(Shared), 5000),

    %% A consumer reads the old timeline from the remote tier up to the
    %% manifest's last chunk.
    {ok, Reader0} = rabbitmq_stream_s3_log_reader:init_offset_reader(0, ReaderCfg),
    ?assertEqual(remote, rabbitmq_stream_s3_log_reader:mode(Reader0)),
    Reader1 = read_until(Reader0, Last),

    %% Leader change: the leader lost its chunks after C.
    ClusterCfg = maps:merge(WriterCfg, #{replica_nodes => [ReplicaNode]}),
    ok = osiris:stop_cluster(ClusterCfg),
    %% C is read once the cluster is stopped: retention can move the first
    %% chunk on while it runs, and truncating after a chunk the log no longer
    %% holds would empty it.
    C = leader_first_chunk(Config),
    ?assert(C > 0 andalso C < Last, {layout, C, Manifest1}),
    truncate_local_log(Config, {1, C}),
    {Writer2, _} = start_cluster(Config, [ReplicaNode], SegmentSize#{epoch => 2}, Remote),

    %% The manifest is cut after C on both nodes.
    ?awaitMatch(
        {#manifest{epochs = [{1, C}]}, 2},
        rabbitmq_stream_s3_manifest_replica:get_manifest_and_epoch(StreamId),
        5000
    ),
    ?awaitMatch(
        {#manifest{epochs = [{1, C}]}, 2},
        erpc:call(ReplicaNode, rabbitmq_stream_s3_manifest_replica, get_manifest_and_epoch, [
            StreamId
        ]),
        5000
    ),

    %% The consumer had delivered chunks after C. It is closed.
    ?assertExit(
        {remote_tier_timeline_changed, StreamId, {1, Last}},
        rabbitmq_stream_s3_log_reader:chunk_iterator(Reader1, 1, undefined)
    ),

    %% Tiering continues on the new timeline.
    [
        begin
            ok = osiris_writer:write(Writer2, Record),
            flush_writer(Writer2)
        end
     || _ <- lists:seq(1, 6)
    ],
    await_offset(Config, C + 4),
    ?assertMatch(
        #manifest{epochs = [{1, C}, {2, _}]},
        rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId)
    ),
    ?awaitMatch(
        #manifest{epochs = [{1, C}, {2, _}]},
        erpc:call(ReplicaNode, rabbitmq_stream_s3_manifest_replica, get_manifest, [StreamId]),
        5000
    ),

    %% The bucket holds exactly the fragments the manifest references at or
    %% above its first offset: the cut objects are gone.
    ?awaitMatch(
        true,
        live_fragment_offsets(StreamId) =:= list_fragment_offsets(Config),
        5000
    ),

    %% Osiris truncated the replica's log to the same point: it holds no chunk
    %% of epoch 1 after C. (Its local retention may since have trimmed the
    %% segments the remote tier holds, now that the new leader has synced it.)
    ReplicaDir = filename:join(
        erpc:call(ReplicaNode, application, get_env, [osiris, data_dir, undefined]),
        maps:get(name, WriterCfg)
    ),
    {_, ReplicaEpochs} = replica_overview(ReplicaNode, ReplicaDir),
    ?assertEqual([], [Id || {1, Id} <- ReplicaEpochs, Id > C]),
    ?assertMatch({2, _}, lists:last(ReplicaEpochs)),
    ok = osiris:stop_cluster(ClusterCfg#{epoch => 2}).

%% The offsets of the fragments the cached manifest references at or above its
%% first offset.
live_fragment_offsets(StreamId) ->
    Manifest = rabbitmq_stream_s3_manifest_replica:get_manifest(StreamId),
    lists:sort([
        O
     || #fragment_ref{offset = O} <- rabbitmq_stream_s3_fragment_iterator:all_refs(
            Manifest, rabbitmq_stream_s3_group_store:get_group_fun(StreamId)
        ),
        O >= Manifest#manifest.first_offset
    ]).

%% The replica's local retention can delete a segment while the overview reads
%% the directory.
replica_overview(Node, Dir) ->
    try
        erpc:call(Node, osiris_log, overview, [Dir])
    catch
        throw:missing_file -> replica_overview(Node, Dir)
    end.

%% Read chunks until the one with ID `Last' has been delivered.
read_until(Reader0, Last) ->
    {ok, #{chunk_id := ChunkId}, _Iter, Reader} =
        rabbitmq_stream_s3_log_reader:chunk_iterator(Reader0, 1, undefined),
    case ChunkId >= Last of
        true -> Reader;
        false -> read_until(Reader, Last)
    end.

reconcile_recovers_replica_after_cache_restart(Config) ->
    %% The per-node manifest_replica singleton holds the replica's per-stream
    %% context and manifest cache in memory. A crash-restart drops both and
    %% nothing re-registers them, so tiering-aware local retention stalls (N5)
    %% and cross-tier reads skip the remote tier (c6). Reconciliation must
    %% re-register the context (replica side) and re-sync the cache through the
    %% writer (writer side).
    StreamId = ?config(stream_id, Config),
    ReplicaNode = ?config(replica_node, Config),
    Cache = rabbitmq_stream_s3_manifest_replica,

    {Writer, _ReplicaPids} = start_cluster(
        Config, [ReplicaNode], #{max_segment_size_bytes => 500}, #{fragment_target_size => 1000}
    ),
    Record = binary:copy(<<"R">>, 300),
    [osiris:write(Writer, undefined, I, Record) || I <- lists:seq(1, 10)],
    ok = await_offset(StreamId, 5),
    %% Replica context + cache are populated.
    ?awaitMatch(true, erpc:call(ReplicaNode, Cache, is_context_registered, [StreamId]), 2000),
    ?awaitMatch({_, N} when N > 0, get_range(Config, ReplicaNode), 2000),

    %% Restart the replica's manifest_replica: context + owned-ETS cache lost.
    OldPid = erpc:call(ReplicaNode, erlang, whereis, [Cache]),
    true = erpc:call(ReplicaNode, erlang, exit, [OldPid, kill]),
    ?awaitMatch(
        P when is_pid(P) andalso P =/= OldPid,
        erpc:call(ReplicaNode, erlang, whereis, [Cache]),
        2000
    ),
    ?assertEqual(false, erpc:call(ReplicaNode, Cache, is_context_registered, [StreamId])),

    %% Replica-side reconcile re-registers the context (N5).
    ok = erpc:call(ReplicaNode, rabbitmq_stream_s3_hooks, reconcile, []),
    ?assertEqual(true, erpc:call(ReplicaNode, Cache, is_context_registered, [StreamId])),

    %% Writer-side reconcile re-syncs the replica through the writer, re-seeding
    %% its cache (c6). Re-run reconcile each poll: the writer must first process
    %% the replica's manifest_replica DOWN that frees it for re-sync.
    ?awaitMatch(
        {_, M} when M > 0,
        begin
            ok = rabbitmq_stream_s3_hooks:reconcile(),
            get_range(Config, ReplicaNode)
        end,
        5000
    ).

%% Read one per-stream replica reader counter by name. This suite starts writers
%% with `reference => StreamId` rather than a queue resource, so the reader
%% registers under init_metrics/2's labelless fallback id.
stream_counter(Config, Name) ->
    StreamId = ?config(stream_id, Config),
    Id = {rabbitmq_stream_s3_replica_reader, StreamId},
    case seshat:counters(rabbitmq_stream_s3, Id, [Name]) of
        #{Name := Value} -> Value;
        undefined -> undefined
    end.

%% Poll a per-stream counter and return the first nonzero value observed. Used to
%% assert the increment size of a single event, which a final total cannot pin
%% down when the event can legitimately recur.
await_first_nonzero(Config, Name, Timeout) ->
    await_first_nonzero(Config, Name, Timeout, erlang:monotonic_time(millisecond)).

await_first_nonzero(Config, Name, Timeout, Start) ->
    case stream_counter(Config, Name) of
        V when is_integer(V) andalso V > 0 ->
            V;
        _ ->
            Elapsed = erlang:monotonic_time(millisecond) - Start,
            case Elapsed > Timeout of
                true ->
                    ct:fail({counter_stayed_zero, Name, Timeout});
                false ->
                    timer:sleep(5),
                    await_first_nonzero(Config, Name, Timeout, Start)
            end
    end.
