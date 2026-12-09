%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_reaper).
-moduledoc """
Batched S3 object deletion.

Collects keys from replica readers, retention evaluation, and the stream
deletion lister, then issues batched DeleteObjects calls (up to 1000 keys
per request).

Every request names its trigger, the reason the objects are deleted, so that
the reaper can count deletions per trigger and log each request with its
stream, trigger, key count and key range. That answers who deleted an object
when one is found missing. Old manifest roots and GC deletions are logged at
debug: a busy stream replaces a root at every commit, and GC logs each object
it deletes already.

Keys arrive two ways:

- `delete_objects/3` casts keys fire-and-forget. The set of keys from
  retention and replica readers is bounded, so a cast cannot grow the
  mailbox without bound.
- `delete_objects_sync/3` submits keys and replies only once they have been
  deleted. `rabbitmq_stream_s3_lister` uses this to page through a stream's
  prefix under backpressure: it lists one page, hands it over synchronously,
  and only lists the next page once this reaper has drained the previous one.
""".

-behaviour(gen_batch_server).

-include("include/rabbitmq_stream_s3.hrl").
-include("include/logging.hrl").
-include_lib("kernel/include/logger.hrl").

-export([start_link/0]).
-export([delete_objects/3, delete_objects_sync/3]).
-export_type([trigger/0]).
-export([init/1, handle_batch/2, terminate/2]).
-export([init_counters/0]).

-define(MAX_BATCH, 1000).
%% The reaper has no upstream caller waiting on a deadline. Under sustained
%% S3 throttling the pool's default 5s checkout timeout can starve the reaper
%% and crash the gen_batch_server. Use a generous timeout consistent with
%% other write-side background work (see `retention_task_timeout`).
-define(DELETE_TIMEOUT_MS, 60_000).

-type trigger() ::
    %% Remote retention removed the objects from the manifest.
    retention
    %% The root a commit replaced.
    | old_root
    %% Kept roots whose grace period passed.
    | root_expiry
    %% Reconciliation cut the manifest after a chunk.
    | truncation
    %% Reconciliation discarded the manifest.
    | reset
    %% Objects uploaded for a change that was not committed.
    | abandoned
    %% Orphan GC.
    | gc
    %% The stream was deleted.
    | stream_deletion.

-define(C_OBJECTS_DELETED, 1).
-define(C_OBJECTS_DELETE_FAILED, 2).
-define(C_RETENTION, 3).
-define(C_OLD_ROOT, 4).
-define(C_ROOT_EXPIRY, 5).
-define(C_TRUNCATION, 6).
-define(C_RESET, 7).
-define(C_ABANDONED, 8).
-define(C_GC, 9).
-define(C_STREAM_DELETION, 10).
-define(COUNTERS, [
    {objects_deleted, ?C_OBJECTS_DELETED, counter,
        "Individual objects confirmed deleted via the reaper"},
    {objects_delete_failed, ?C_OBJECTS_DELETE_FAILED, counter,
        "Individual objects the reaper could not confirm deleted, left for orphan GC"},
    {objects_delete_requested_retention, ?C_RETENTION, counter,
        "Objects submitted for deletion because remote retention removed them"},
    {objects_delete_requested_old_root, ?C_OLD_ROOT, counter,
        "Manifest roots submitted for deletion because a commit replaced them"},
    {objects_delete_requested_root_expiry, ?C_ROOT_EXPIRY, counter,
        "Kept manifest roots submitted for deletion because their grace period passed"},
    {objects_delete_requested_truncation, ?C_TRUNCATION, counter,
        "Objects submitted for deletion because reconciliation cut the manifest"},
    {objects_delete_requested_reset, ?C_RESET, counter,
        "Objects submitted for deletion because reconciliation discarded the manifest"},
    {objects_delete_requested_abandoned, ?C_ABANDONED, counter,
        "Objects submitted for deletion because the change they were uploaded for was not committed"},
    {objects_delete_requested_gc, ?C_GC, counter, "Objects submitted for deletion by orphan GC"},
    {objects_delete_requested_stream_deletion, ?C_STREAM_DELETION, counter,
        "Objects submitted for deletion because their stream was deleted"}
]).
-define(COUNTER_KEY, {?MODULE, counter}).

-record(state, {}).

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_batch_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-doc "Send object keys for batched deletion.".
-spec delete_objects(stream_id(), trigger(), [rabbitmq_stream_s3:key()]) -> ok.
delete_objects(_StreamId, _Trigger, []) ->
    ok;
delete_objects(StreamId, Trigger, Keys) ->
    gen_batch_server:cast(?MODULE, {delete, StreamId, Trigger, Keys}).

-doc """
Send object keys for batched deletion and block until they are deleted.

Returns `ok` once this batch has been processed, regardless of whether every
individual object was confirmed deleted (unconfirmed ones are left for orphan
GC). This is the backpressure primitive the lister relies on: the reply does
not arrive until the reaper has drained the batch.

The call waits `infinity`. Each S3 request the reaper makes is individually
bounded by `?DELETE_TIMEOUT_MS`, so `handle_batch` always completes in bounded
time; a finite call timeout here would instead measure the caller's wait
against the whole batch (which folds in unrelated fire-and-forget casts and
splits into up to `?MAX_BATCH`-key sub-batches run sequentially) and could
crash the lister while deletion is still making progress.
""".
-spec delete_objects_sync(stream_id(), trigger(), [rabbitmq_stream_s3:key()]) -> ok.
delete_objects_sync(_StreamId, _Trigger, []) ->
    ok;
delete_objects_sync(StreamId, Trigger, Keys) ->
    gen_batch_server:call(?MODULE, {delete, StreamId, Trigger, Keys}, infinity).

init([]) ->
    logger:set_process_metadata(#{domain => ?RMQLOG_DOMAIN_STREAM_S3}),
    {ok, #state{}}.

handle_batch(Ops, State) ->
    lists:foreach(fun record_request/1, Ops),
    Keys = collect(Ops),
    _ = delete_batched(Keys),
    {ok, replies(Ops), State}.

terminate(_Reason, _State) ->
    ok.

%% ------------------------------------------------------------------
%% Internal
%% ------------------------------------------------------------------

%% Keys arrive from both fire-and-forget casts and synchronous calls.
collect(Ops) ->
    lists:append([keys(Op) || Op <- Ops]).

keys({cast, {delete, _StreamId, _Trigger, K}}) -> K;
keys({call, _From, {delete, _StreamId, _Trigger, K}}) -> K;
keys(_) -> [].

record_request({cast, Request}) ->
    record_request(Request);
record_request({call, _From, Request}) ->
    record_request(Request);
record_request({delete, StreamId, Trigger, Keys}) ->
    inc(trigger_counter(Trigger), length(Keys)),
    Level =
        case Trigger of
            old_root -> debug;
            gc -> debug;
            _ -> info
        end,
    ?LOG(
        Level,
        "Deleting ~b objects of stream ~ts (~ts): ~ts to ~ts",
        [length(Keys), StreamId, Trigger, lists:min(Keys), lists:max(Keys)]
    );
record_request(_) ->
    ok.

trigger_counter(retention) -> ?C_RETENTION;
trigger_counter(old_root) -> ?C_OLD_ROOT;
trigger_counter(root_expiry) -> ?C_ROOT_EXPIRY;
trigger_counter(truncation) -> ?C_TRUNCATION;
trigger_counter(reset) -> ?C_RESET;
trigger_counter(abandoned) -> ?C_ABANDONED;
trigger_counter(gc) -> ?C_GC;
trigger_counter(stream_deletion) -> ?C_STREAM_DELETION.

%% Reply to every synchronous caller once its batch has been deleted above.
replies(Ops) ->
    [{reply, From, ok} || {call, From, {delete, _, _, _}} <- Ops].

delete_batched([]) ->
    ok;
delete_batched(Keys) when length(Keys) =< ?MAX_BATCH ->
    delete_batch(Keys);
delete_batched(Keys) ->
    {Batch, Rest} = lists:split(?MAX_BATCH, Keys),
    delete_batch(Batch),
    delete_batched(Rest).

%% Count only objects S3 confirms deleted. A DeleteObjects request can return a
%% 200 while reporting per-key failures, and the whole request can fail outright;
%% in both cases the unconfirmed objects are left for orphan GC, so they must not
%% inflate the deleted counter.
delete_batch(Batch) ->
    N = length(Batch),
    case rabbitmq_stream_s3_api:delete(Batch, #{timeout => ?DELETE_TIMEOUT_MS}) of
        ok ->
            inc(?C_OBJECTS_DELETED, N);
        {error, {delete_errors, Errors}} ->
            Failed = length(Errors),
            inc(?C_OBJECTS_DELETED, N - Failed),
            inc(?C_OBJECTS_DELETE_FAILED, Failed),
            %% A delete failure is a routine transient (throttling, a transient
            %% S3 error) and orphan GC reclaims what we miss, so this is info, not
            %% a warning. The objects_delete_failed counter is the alertable signal.
            ?LOG_INFO(
                "Reaper could not delete ~b of ~b objects; leaving them for GC. "
                "First failures: ~p",
                [Failed, N, lists:sublist(Errors, 5)]
            );
        {error, Reason} ->
            inc(?C_OBJECTS_DELETE_FAILED, N),
            ?LOG_INFO(
                "Reaper delete request for ~b objects failed: ~p; leaving them for GC",
                [N, Reason]
            )
    end.

%% ------------------------------------------------------------------
%% Counters
%% ------------------------------------------------------------------

-spec init_counters() -> ok.
init_counters() ->
    Cnt = seshat:new(rabbitmq_stream_s3, ?MODULE, ?COUNTERS, #{module => ?MODULE}),
    persistent_term:put(?COUNTER_KEY, Cnt),
    ok.

inc(Idx, N) ->
    case persistent_term:get(?COUNTER_KEY, undefined) of
        undefined -> ok;
        Cnt -> counters:add(Cnt, Idx, N)
    end.
