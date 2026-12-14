%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_hooks).
-moduledoc """
Implementation of `osiris_log_hooks` for the tiered storage plugin.

This module is set as the `log_hooks` application env for osiris on
plugin start. It receives callbacks at writer/acceptor init and when
retention is updated.
""".

-behaviour(osiris_log_hooks).

-include("include/rabbitmq_stream_s3.hrl").
-include("include/logging.hrl").
-include_lib("kernel/include/logger.hrl").

-import_record(rabbitmq_stream_s3_manifest, [entry, manifest]).

-export([
    on_init/3,
    on_retention_updated/2,
    on_retention_evaluated/2,
    local_retention_fun/2,
    discover/0,
    reconcile/0
]).

-doc """
Called early in `osiris_log:init/2` before the config is consumed.

For writers: spawns the remote replica reader.
For acceptors: registers with the writer's remote replica reader for
manifest broadcast.
Both: appends the local retention function.
""".
-spec on_init(writer | acceptor, pid(), osiris_log:config()) -> osiris_log:config().
on_init(writer, Pid, #{name := Name, dir := Dir, shared := Shared, counter := Counter} = Config) ->
    StreamId = rabbitmq_stream_s3:ensure_stream_id(Name),
    RemoteConfig = maps:get(remote_config, Config, #{}),
    Reference = maps:get(reference, Config, undefined),
    Epoch = maps:get(epoch, Config, 0),
    %% Pass user retention specs (max_bytes, max_age) for remote tier evaluation.
    %% Filter out the {'fun', ...} specs we add — those are for local retention only.
    UserRetention = [S || S <- maps:get(retention, Config, []), element(1, S) =/= 'fun'],
    ReaderConfig = RemoteConfig#{
        stream => StreamId,
        writer_pid => Pid,
        dir => iolist_to_binary(Dir),
        shared => Shared,
        counter => Counter,
        reference => Reference,
        epoch => Epoch,
        retention => UserRetention
    },
    %% A supervisor in the start path can be gone: Osiris calls this hook until
    %% the hooks are unset, which happens after the plugin's supervision tree
    %% has stopped, and the top supervisor can be restarting the reader
    %% supervisor. Discovery when the plugin starts again, or periodic
    %% reconciliation, attaches a reader to the writer later.
    StartResult =
        try
            rabbitmq_stream_s3_replica_reader_sup:start_child(ReaderConfig)
        catch
            exit:{noproc, _} -> {error, noproc};
            exit:{shutdown, _} -> {error, shutdown}
        end,
    case StartResult of
        {ok, _} ->
            ok;
        %% A replica reader may already exist for this stream on this node:
        %% discover/0 ran first at plugin (re)enable, or a prior incarnation
        %% has not finished terminating. The reader is registered by
        %% {StreamId, node()}, not by writer pid, so start_child returns
        %% {already_started, _} on that race. Tolerate it instead of letting a
        %% badmatch crash osiris_log:init/2 and take down the writer's log init
        %% on the discovery/restart race. Mirrors the discovery path in
        %% attach_writer/1.
        {error, {already_started, _}} ->
            ok;
        %% A failure to start the tiering reader, including an absent
        %% supervisor, must not crash the writer's log init: the stream still
        %% functions on local disk. Surface it rather than swallowing it. (A
        %% start failure still leaves the stream un-tiered; surfacing that more
        %% loudly is a separate, larger change.)
        {error, Reason} ->
            ?LOG_WARNING(
                "Failed to start remote replica reader for stream ~ts: ~p",
                [StreamId, Reason],
                #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
            )
    end,
    append_retention(StreamId, Epoch, Config);
on_init(acceptor, Pid, #{name := Name, leader_pid := LeaderPid, counter := Counter} = Config) ->
    StreamId = rabbitmq_stream_s3:ensure_stream_id(Name),
    WriterNode = node(LeaderPid),
    gen_server:cast(
        {via, rabbitmq_stream_s3_registry, {StreamId, WriterNode}},
        {register_acceptor, node()}
    ),
    Shared = maps:get(shared, Config),
    Dir = maps:get(dir, Config),
    %% register_replica_context marks the cache row pending before the member
    %% finishes init, so a consumer attaching on this node fails closed (and
    %% retries) until the writer's sync lands, rather than serving from the
    %% local tier alone.
    Epoch = maps:get(epoch, Config, undefined),
    _ = rabbitmq_stream_s3_manifest_replica:register_replica_context(
        StreamId, Pid, Dir, Shared, Counter, Epoch
    ),
    append_retention(StreamId, Epoch, Config);
on_init(acceptor, Pid, #{name := Name, counter := Counter} = Config) ->
    StreamId = rabbitmq_stream_s3:ensure_stream_id(Name),
    Shared = maps:get(shared, Config),
    Dir = maps:get(dir, Config),
    %% No leader is known yet, so no sync can be requested here; the writer's
    %% periodic replica reconciliation will register this node and sync it.
    %% Until then readers fail closed on the pending row that
    %% register_replica_context marks.
    Epoch = maps:get(epoch, Config, undefined),
    _ = rabbitmq_stream_s3_manifest_replica:register_replica_context(
        StreamId, Pid, Dir, Shared, Counter, Epoch
    ),
    append_retention(StreamId, Epoch, Config).

-doc """
Called when retention is updated on a running stream.

Re-appends the local retention function and notifies the remote replica
reader of the new user spec (if one exists locally).
""".
-spec on_retention_updated([osiris:retention_spec()], map()) -> [osiris:retention_spec()].
on_retention_updated(Retention, #{name := Name} = Log) ->
    StreamId = rabbitmq_stream_s3:ensure_stream_id(Name),
    case Log of
        #{epoch := _} ->
            ok;
        _ ->
            ?LOG_WARNING(
                "Osiris did not pass the member's epoch for stream ~ts, so local "
                "retention will not delete segments the remote tier holds",
                [StreamId],
                #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
            )
    end,
    case rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}) of
        undefined -> ok;
        Pid -> gen_server:cast(Pid, {retention_updated, Retention})
    end,
    %% An Osiris that does not pass the member's epoch gets a fun that never
    %% trims on the manifest.
    [{'fun', local_retention_fun(StreamId, maps:get(epoch, Log, undefined))} | Retention].

-doc """
Called after retention evaluation sets the first_offset and
first_timestamp counters.

osiris sets both counters from the local tier's oldest surviving segment.
This overrides them with the manifest's first offset and first timestamp
when the remote tier holds older data than the local tier. Without this,
the management UI reports only the local segment window: the message count
is too low and, because local retention keeps deleting old segments, the
"first timestamp" (oldest message) keeps marching forward even though that
data still lives in the remote tier.

The offset and timestamp must be corrected together. They describe the same
oldest record, so taking the min independently is consistent: the remote
tier's first offset and first timestamp both belong to the same chunk, which
is older than anything still on local disk whenever the remote tier is
non-empty.
""".
-spec on_retention_evaluated(counters:counters_ref(), map()) -> ok.
on_retention_evaluated(Cnt, #{name := Name}) ->
    StreamId = rabbitmq_stream_s3:ensure_stream_id(Name),
    %% An empty manifest carries a sentinel first_timestamp
    %% of -1, which must never reach the counter. get_range/1 returns `empty`
    %% in that case, so the override only runs when the remote tier actually
    %% holds data and its first_timestamp is a real timestamp.
    rabbitmq_stream_s3_manifest_replica:with_manifest(StreamId, #{
        resolved => fun(#manifest{first_offset = RemoteFirst, first_timestamp = RemoteFirstTs} = M) ->
            case rabbitmq_stream_s3_manifest:is_empty(M) of
                true ->
                    ok;
                false ->
                    LocalFirst = counters:get(Cnt, ?C_OSIRIS_LOG_FIRST_OFFSET),
                    counters:put(Cnt, ?C_OSIRIS_LOG_FIRST_OFFSET, min(LocalFirst, RemoteFirst)),
                    LocalFirstTs = counters:get(Cnt, ?C_OSIRIS_LOG_FIRST_TIMESTAMP),
                    counters:put(
                        Cnt, ?C_OSIRIS_LOG_FIRST_TIMESTAMP, min(LocalFirstTs, RemoteFirstTs)
                    )
            end
        end,
        %% Not yet resolved (explicitly pending, or no row at all): nothing
        %% known to override the counters with.
        pending => fun() -> ok end
    }).

-doc """
Discover existing osiris writers and replicas on this node and attach
the plugin to them. Called on plugin start to handle streams that were
already running before the plugin was enabled (or re-enabled).
""".
-spec discover() -> ok.
discover() ->
    Children =
        try
            supervisor:which_children(osiris_server_sup)
        catch
            exit:{noproc, _} -> []
        end,
    lists:foreach(fun discover_child/1, Children).

-doc """
Periodic reconciliation of the plugin's attachment to local osiris processes,
driven by `rabbitmq_stream_s3_reconciler`.

For each local osiris writer:
- if it has no replica reader (the writer-restart `already_started` race, a
  parked reader, or one that never started), attach one, and
- otherwise poke its reader to re-sync any replica node that dropped out of its
  broadcast set — a replica drops out when its `manifest_replica` restarted and
  the monitored DOWN removed it, leaving the replica's manifest cache empty. The
  re-sync goes through the writer's own replication state, so no queue-record or
  coordinator lookup is involved.

For each local osiris replica:
- if its `manifest_replica` context is missing (dropped when the per-node cache
  singleton restarted), re-register it so tiering-aware local retention resumes.

Streams the plugin is already attached to are skipped, so a steady-state tick
neither restarts readers, re-runs retention updates, nor re-registers contexts.
""".
-spec reconcile() -> ok.
reconcile() ->
    Children =
        try
            supervisor:which_children(osiris_server_sup)
        catch
            exit:{noproc, _} -> []
        end,
    lists:foreach(fun reconcile_child/1, Children).

%% ------------------------------------------------------------------
%% Internal
%% ------------------------------------------------------------------

reconcile_child({_Id, Pid, worker, [osiris_writer]}) when is_pid(Pid) ->
    try
        StreamId = stream_id_of(Pid),
        case rabbitmq_stream_s3_registry:whereis_name({StreamId, node()}) of
            ReaderPid when is_pid(ReaderPid) ->
                %% A reader is attached. If it is bound to a stale writer it is
                %% already stopping (it monitors that writer's DOWN), so the next
                %% tick sees no reader and attaches; do not disturb it here.
                %% Otherwise poke it to re-sync any replica that fell out of its
                %% broadcast set after the replica's manifest_replica restarted.
                gen_server:cast(ReaderPid, reconcile_replicas);
            undefined ->
                ?LOG_INFO(
                    "Reconciliation: writer ~p for stream ~ts has no replica "
                    "reader; attaching",
                    [Pid, StreamId],
                    #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
                ),
                attach_writer(Pid)
        end
    catch
        Class:Reason ->
            ?LOG_WARNING(
                "Reconciliation could not attach tiering to writer ~p: ~ts:~p",
                [Pid, Class, Reason],
                #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
            )
    end;
reconcile_child({_Id, Pid, worker, [osiris_replica]}) when is_pid(Pid) ->
    try
        StreamId = stream_id_of(Pid),
        case rabbitmq_stream_s3_manifest_replica:is_context_registered(StreamId) of
            true ->
                %% Context is registered, but the row may still be wedged in
                %% pending with no applied sync (rabbitmq_stream_s3#362): a
                %% member-restart burst can leave the final re-registration
                %% unable to request a sync, and once publishing stops no edits
                %% arrive to gap-detect and re-request one. Re-request a sync
                %% from the writer when the row is unresolved. The writer's
                %% register_acceptor handler re-syncs idempotently, so this is a
                %% no-op once the row resolves.
                maybe_resync_pending_replica(Pid, StreamId);
            false ->
                ?LOG_INFO(
                    "Reconciliation: replica ~p for stream ~ts has no manifest "
                    "context; re-registering",
                    [Pid, StreamId],
                    #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
                ),
                register_replica_context(Pid, StreamId)
        end
    catch
        Class:Reason ->
            ?LOG_WARNING(
                "Reconciliation could not reconcile replica ~p: ~ts:~p",
                [Pid, Class, Reason],
                #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
            )
    end;
reconcile_child(_) ->
    ok.

stream_id_of(Pid) ->
    #{name := Name} = osiris_util:get_reader_context(Pid),
    rabbitmq_stream_s3:ensure_stream_id(Name).

%% Re-register a discovered replica's context with the per-node manifest_replica
%% so tiering-aware local retention resumes. Unlike attach_replica/1 this neither
%% registers with the writer (the writer re-syncs the cache itself via
%% reconcile_replicas) nor re-injects the retention fun (already on the live
%% replica), and so needs no leader-node/queue-record lookup.
register_replica_context(Pid, StreamId) ->
    #{dir := Dir, shared := Shared, reference := Reference} =
        osiris_util:get_reader_context(Pid),
    Counter = osiris_counters:fetch({osiris_replica, Reference}),
    Epoch = counters_epoch({osiris_replica, Reference}),
    rabbitmq_stream_s3_manifest_replica:register_replica_context(
        StreamId, Pid, Dir, Shared, Counter, Epoch
    ).

%% Re-request a manifest sync for a replica whose context is registered but
%% whose cache row is still pending with no applied sync (rabbitmq_stream_s3#362).
%% Sends {register_acceptor, node()} to the writer, whose handler re-syncs the
%% persisted manifest idempotently. A resolved row reports not-awaiting, so this
%% is a no-op on the steady-state ticks. The writer node comes from the queue
%% record, the same source discover-time re-registration uses.
maybe_resync_pending_replica(Pid, StreamId) ->
    case rabbitmq_stream_s3_manifest_replica:is_awaiting_sync(StreamId) of
        false ->
            ok;
        true ->
            #{reference := Reference} = osiris_util:get_reader_context(Pid),
            case register_with_writer(StreamId, Reference) of
                {ok, WriterNode} ->
                    ?LOG_INFO(
                        "Reconciliation: replica for stream ~ts is registered but "
                        "still awaiting its first sync; re-requested a sync from "
                        "writer node ~p",
                        [StreamId, WriterNode],
                        #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
                    );
                error ->
                    ok
            end
    end.

%% Look up the stream's writer node from the queue record and register this
%% node as an acceptor with the writer's replica reader for manifest broadcast.
%% The writer's register_acceptor handler re-syncs the persisted manifest
%% idempotently. Returns {ok, WriterNode} so callers can log, or error when the
%% queue record is unavailable (the writer's replica reader isn't up yet; the
%% cast is skipped and the replica reader will proactively sync us on startup).
register_with_writer(StreamId, Reference) ->
    case rabbit_amqqueue:lookup(Reference) of
        {ok, Q} ->
            WriterNode = maps:get(leader_node, amqqueue:get_type_state(Q)),
            gen_server:cast(
                {via, rabbitmq_stream_s3_registry, {StreamId, WriterNode}},
                {register_acceptor, node()}
            ),
            {ok, WriterNode};
        _ ->
            error
    end.

%% The member's epoch from its Osiris counters, or `undefined' before Osiris has
%% set it, in which case manifest-driven local retention does not trim.
counters_epoch(Key) ->
    case osiris_counters:overview(Key) of
        #{epoch := Epoch} -> Epoch;
        _ -> undefined
    end.

append_retention(StreamId, Epoch, Config) ->
    Fun = {'fun', local_retention_fun(StreamId, Epoch)},
    maps:update_with(retention, fun(R) -> [Fun | R] end, [Fun], Config).

discover_child({_Id, Pid, worker, [osiris_writer]}) when is_pid(Pid) ->
    try
        attach_writer(Pid)
    catch
        Class:Reason ->
            ?LOG_WARNING(
                "Failed to attach tiering to discovered writer ~p: ~ts:~p. "
                "This stream will not tier until its writer restarts",
                [Pid, Class, Reason],
                #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
            )
    end;
discover_child({_Id, Pid, worker, [osiris_replica]}) when is_pid(Pid) ->
    try
        attach_replica(Pid)
    catch
        Class:Reason ->
            ?LOG_WARNING(
                "Failed to attach tiering to discovered replica ~p: ~ts:~p",
                [Pid, Class, Reason],
                #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
            )
    end;
discover_child(_) ->
    ok.

attach_writer(Pid) ->
    #{name := Name, dir := Dir, shared := Shared, reference := Reference} =
        osiris_util:get_reader_context(Pid),
    StreamId = rabbitmq_stream_s3:ensure_stream_id(Name),
    %% Seshat registers writer counters under {osiris_writer, Reference}.
    Counter = osiris_counters:fetch({osiris_writer, Reference}),
    Epoch = counters_epoch({osiris_writer, Reference}),
    %% Start the replica reader with no remote retention: its authoritative
    %% value is set just below by the update_retention/2 call, whose
    %% on_retention_updated/2 hook casts the preserved policy to the reader.
    Config = #{
        stream => StreamId,
        writer_pid => Pid,
        dir => iolist_to_binary(Dir),
        shared => Shared,
        counter => Counter,
        reference => Reference,
        epoch => Epoch,
        retention => []
    },
    case rabbitmq_stream_s3_replica_reader_sup:start_child(Config) of
        {ok, _} ->
            ok;
        {error, {already_started, _}} ->
            ok;
        {error, Reason} ->
            ?LOG_WARNING(
                "Failed to attach tiering reader to discovered writer for "
                "stream ~ts: ~p. This stream will not tier until its writer "
                "restarts",
                [StreamId, Reason],
                #{domain => ?RMQLOG_DOMAIN_STREAM_S3}
            )
    end,
    %% Inject the local-tier retention fun into the running writer while
    %% preserving its configured max-bytes/max-age policy. Updating via a
    %% transform reads the writer's *current* spec, so discovery neither
    %% re-reads the policy from the queue record (which can fail transiently and
    %% would then wipe the live policy) nor clobbers it. osiris runs
    %% on_retention_updated/2 on the result, which re-adds exactly one fun and
    %% casts the preserved policy to the replica reader started above.
    osiris:update_retention(Pid, retention_transform()).

attach_replica(Pid) ->
    #{name := Name, dir := Dir, shared := Shared, reference := Reference} =
        osiris_util:get_reader_context(Pid),
    StreamId = rabbitmq_stream_s3:ensure_stream_id(Name),
    %% Seshat registers replica counters under {osiris_replica, Reference}.
    Counter = osiris_counters:fetch({osiris_replica, Reference}),
    Epoch = counters_epoch({osiris_replica, Reference}),
    %% Same pending marker as on_init(acceptor, ...), applied by
    %% register_replica_context: readers fail closed until the writer's sync
    %% lands. Re-discovery of an already synced replica changes nothing.
    _ = rabbitmq_stream_s3_manifest_replica:register_replica_context(
        StreamId, Pid, Dir, Shared, Counter, Epoch
    ),
    %% Register with the writer's replica reader for manifest broadcast.
    %% If the writer's replica reader isn't up yet, the cast is skipped;
    %% the replica reader will proactively sync us on its startup.
    _ = register_with_writer(StreamId, Reference),
    %% Inject the local-tier retention fun into the running replica while
    %% preserving its configured policy, via the same current-spec transform
    %% as attach_writer/1.
    osiris:update_retention(Pid, retention_transform()).

%% Transform passed to osiris:update_retention/2 on discovery re-attach. It
%% drops any local-tier retention fun from the stream's current spec and keeps
%% the user's max-bytes/max-age policy. osiris then runs on_retention_updated/2
%% on the result, which re-adds exactly one fun (so funs do not accumulate
%% across repeated discovery) and casts the preserved policy to the replica
%% reader. Reading the policy from the stream's own current spec is why
%% discovery no longer depends on a queue-record lookup: a transient lookup
%% failure used to be collapsed to [], which silently wiped the configured
%% policy and stopped local-tier offload (filling local disk).
-spec retention_transform() -> fun(([osiris:retention_spec()]) -> [osiris:retention_spec()]).
retention_transform() ->
    fun(CurrentSpec) ->
        [Spec || Spec <- CurrentSpec, element(1, Spec) =/= 'fun']
    end.

-doc """
The local retention fun of a member in `Epoch`: delete the segments the remote
tier holds, keeping the one that holds the manifest's last chunk.

It trims only when this node's cached manifest was written in the member's own
epoch. After a leader change, the new leader's row reaches the new epoch only
through the commit that follows reconciliation, and a replica's only through
the new leader's first sync. Until then the cached manifest may describe
chunks of another timeline at offsets where the member holds the leader's, and
trimming by offset would delete chunks the remote tier does not hold. A
member in an older epoch, for example on a partitioned node, trims against
that epoch's manifest, which matches its log.
""".
-spec local_retention_fun(
    stream_id(),
    rabbitmq_stream_s3:epoch() | undefined | fun(() -> rabbitmq_stream_s3:epoch() | undefined)
) ->
    fun(([filename()]) -> {[filename()], [filename()]}).
local_retention_fun(StreamId, EpochFun) when is_function(EpochFun, 0) ->
    fun(IdxFiles) -> (local_retention_fun(StreamId, EpochFun()))(IdxFiles) end;
local_retention_fun(StreamId, Epoch) ->
    fun(IdxFiles) ->
        case rabbitmq_stream_s3_manifest_replica:get_manifest_and_epoch(StreamId) of
            {#manifest{next_offset = NextOffset} = Manifest, Epoch} when is_integer(Epoch) ->
                case rabbitmq_stream_s3_manifest:is_empty(Manifest) of
                    false -> eval_local_retention(IdxFiles, NextOffset);
                    true -> {[], IdxFiles}
                end;
            _ ->
                {[], IdxFiles}
        end
    end.

-spec eval_local_retention(IdxFiles :: [filename()], rabbitmq_stream_s3:offset()) ->
    {ToDelete :: [filename()], ToKeep :: [filename(), ...]}.
eval_local_retention(IdxFiles, NextTieredOffset) ->
    %% Always keep the current active segment no matter what the last tiered
    %% offset is.
    eval_local_retention(lists:reverse(IdxFiles), NextTieredOffset, [], []).

eval_local_retention([], _NextTieredOffset, ToDelete, ToKeep) ->
    %% Always keep the current active segment no matter what the last tiered
    %% offset is.
    {lists:reverse(ToDelete), ToKeep};
eval_local_retention([IdxFile | Rest], NextTieredOffset, ToDelete, ToKeep) ->
    Offset = rabbitmq_stream_s3:index_file_offset(IdxFile),
    %% Keep the segments from the one that holds the manifest's last chunk
    %% (`NextTieredOffset - 1') on. When `Offset =:= NextTieredOffset' the
    %% segment before this one holds the last chunk, and reconciliation after
    %% a leader change needs it to find the common point.
    case Offset >= NextTieredOffset of
        true ->
            eval_local_retention(Rest, NextTieredOffset, ToDelete, [IdxFile | ToKeep]);
        false ->
            {lists:reverse(Rest), [IdxFile | ToKeep]}
    end.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

eval_local_retention_test() ->
    Idxs = fun(Offsets) ->
        [rabbitmq_stream_s3:offset_filename(O, <<"index">>) || O <- Offsets]
    end,
    IdxFiles = Idxs([0, 100, 200, 300, 400]),
    ?assertEqual(
        {Idxs([0, 100]), Idxs([200, 300, 400])},
        eval_local_retention(IdxFiles, 251)
    ),
    %% Always keep the current segment:
    ?assertEqual(
        {Idxs([0, 100, 200, 300]), Idxs([400])},
        eval_local_retention(IdxFiles, 451)
    ),
    ?assertEqual(
        {Idxs([0, 100, 200]), Idxs([300, 400])},
        eval_local_retention(IdxFiles, 301)
    ),
    ?assertEqual(
        {[], IdxFiles},
        eval_local_retention(IdxFiles, 0)
    ),
    %% On a segment boundary, the segment that holds the last chunk is kept.
    ?assertEqual(
        {Idxs([0, 100]), Idxs([200, 300, 400])},
        eval_local_retention(IdxFiles, 300)
    ),
    ?assertEqual(
        {Idxs([0, 100, 200]), Idxs([300, 400])},
        eval_local_retention(IdxFiles, 400)
    ),
    ok.

local_retention_gate_test_() ->
    {setup,
        fun() ->
            {ok, Pid} = rabbitmq_stream_s3_manifest_replica:start_link(),
            unlink(Pid),
            Pid
        end,
        fun(Pid) -> gen_server:stop(Pid) end, fun(_) ->
            Stream = <<"gate-stream">>,
            Idxs = [rabbitmq_stream_s3:offset_filename(O, <<"index">>) || O <- [0, 100, 200]],
            Manifest = #manifest{
                first_offset = 0,
                next_offset = 150,
                entries = rabbitmq_stream_s3_manifest:entries([
                    #entry{
                        offset = 0, first_timestamp = 0, last_timestamp = 0, size = 1, uid = 1
                    }
                ]),
                epochs = [{2, 149}]
            },
            Eval = fun(Epoch) -> (local_retention_fun(Stream, Epoch))(Idxs) end,
            Keep = {[], Idxs},
            Trim = {[hd(Idxs)], tl(Idxs)},
            [
                %% No cached manifest.
                ?_assertEqual(Keep, Eval(2)),
                {inorder, [
                    ?_assertEqual(
                        ok, rabbitmq_stream_s3_manifest_replica:put_manifest(Stream, Manifest, 2)
                    ),
                    ?_assertEqual(Trim, Eval(2)),
                    %% A member in another epoch, or of unknown epoch, keeps
                    %% everything.
                    ?_assertEqual(Keep, Eval(3)),
                    ?_assertEqual(Keep, Eval(1)),
                    ?_assertEqual(Keep, Eval(undefined)),
                    %% The epoch can be read when the run executes.
                    ?_assertEqual(Trim, Eval(fun() -> 2 end)),
                    ?_assertEqual(Keep, Eval(fun() -> undefined end)),
                    %% A manifest cached without an epoch is never trimmed against.
                    ?_assertEqual(
                        ok, rabbitmq_stream_s3_manifest_replica:put_manifest(Stream, Manifest)
                    ),
                    ?_assertEqual(Keep, Eval(undefined))
                ]}
            ]
        end}.
-endif.
