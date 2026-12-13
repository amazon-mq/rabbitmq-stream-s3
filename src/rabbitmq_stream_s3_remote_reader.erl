%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_remote_reader).
-moduledoc """
A gen_server process which reads stream data from the remote tier.

This process bridges async S3 responses and the synchronous log reader.
All decision logic (buffering, reassembly, prefetch sizing and concurrency,
retry, fragment transitions) lives in `rabbitmq_stream_s3_remote_reader_core`.
This module translates external events (gun messages, timer fires, gen_server
calls) into core events, feeds them to the core, and executes the resulting
effects.

## Effect execution

Effects returned by the core are executed in a loop. Some effects produce
immediate results that feed back into the core (e.g. `lookup_manifest_range`
resolves from the local manifest cache). The loop continues until no more
synchronous feedback is generated.
""".

-include_lib("kernel/include/logger.hrl").
-include_lib("stdlib/include/assert.hrl").
-include("include/rabbitmq_stream_s3.hrl").
-include("include/logging.hrl").

-import_record(rabbitmq_stream_s3, [fragment_ref]).
-import_record(rabbitmq_stream_s3_log_reader, [remote_location]).
-import_record(rabbitmq_stream_s3_manifest, [entry, manifest]).

-behaviour(gen_server).

-record(cfg, {
    request_timeout_ms :: pos_integer()
}).

-define(C_BUFFER_HIT, 1).
-define(C_BUFFER_MISS, 2).
-define(C_FRAGMENT_TRANSITION, 3).
-define(C_REQUESTS_IN_FLIGHT, 4).
-define(C_READ_DURATION_MS, 5).
-define(C_READ, 6).
-define(C_TOTAL_REQUESTS, 7).
-define(C_FATAL_ERRORS, 8).
-define(C_INFLIGHT_TARGET, 9).
-define(C_FETCH_RATE, 10).
-define(C_STALL_TARGET, 11).
-define(C_STALL_DEPTH, 12).
-define(C_STALL_BUFFER, 13).
-define(C_STALL_REACH, 14).
-define(C_STALL_PEEK_FAILED, 15).
-define(C_SERVE_RATE, 16).
-define(C_FETCH_CEILING, 17).
-define(C_MEMORY_CEILING, 18).
-define(C_COMMITTED, 19).
-define(C_BUFFERED, 20).
-define(C_STALL_FETCH_BUDGET, 21).
-define(C_REFERENCED_FRAGMENT_MISSING, 22).

%% How long a reader waits for its manifest cache to reach the committed
%% revision before it reports a referenced fragment missing.
-define(MISSING_RECHECKS, 20).
-define(MISSING_RECHECK_MS, 100).
-define(COUNTER_KEY, {rabbitmq_stream_s3_remote_reader, counter}).
-define(COUNTERS, [
    {buffer_hit, ?C_BUFFER_HIT, counter, "Number of reads served from the buffer"},
    {buffer_miss, ?C_BUFFER_MISS, counter, "Number of reads that had to await async data"},
    {fragment_transition, ?C_FRAGMENT_TRANSITION, counter, "Number of fragment transitions"},
    {requests_in_flight, ?C_REQUESTS_IN_FLIGHT, gauge,
        "Current number of in-flight async requests"},
    {read_duration_ms, ?C_READ_DURATION_MS, counter, "Total milliseconds spent in read calls"},
    {read, ?C_READ, counter, "Number of read/4,5 calls"},
    {remote_reader_total_requests, ?C_TOTAL_REQUESTS, counter, "Number of S3 requests initiated"},
    {remote_reader_fatal_errors, ?C_FATAL_ERRORS, counter,
        "Number of remote readers stopped by a non-retryable S3 error"},
    %% What the reader is aiming for, against `requests_in_flight` for what it
    %% is achieving. Without both, the two questions an operator has about a slow
    %% remote read - is the reader aiming low, or aiming high and not getting
    %% there - are indistinguishable from outside the process.
    {remote_reader_inflight_target, ?C_INFLIGHT_TARGET, gauge,
        "Requests the remote reader is currently aiming to keep in flight"},
    %% The reading the concurrency search acts on. Against `inflight_target` it
    %% separates a target that settled low because concurrency stopped paying
    %% from one settled on noisy samples.
    {remote_reader_fetch_rate_bytes, ?C_FETCH_RATE, gauge,
        "Bytes per second measured over the remote reader's last tuning sample"},
    %% The other end of the reader, over the same sample. The pair is what says
    %% which end the ceiling is at: a serve rate that holds flat while the fetch
    %% side is given more concurrency puts it downstream of this reader
    %% altogether, and no prefetch setting will move it.
    {remote_reader_serve_rate_bytes, ?C_SERVE_RATE, gauge,
        "Bytes per second handed to the consumer over the remote reader's last sample"},
    %% One of these per placement pass, naming the bound that stopped it. They
    %% partition the passes, so the shares answer "what governs this reader's
    %% bandwidth?" - and each names the single setting that would raise it.
    {remote_reader_prefetch_stall_target, ?C_STALL_TARGET, counter,
        "Placement passes stopped by the concurrency target (raise it, or let auto-tune)"},
    {remote_reader_prefetch_stall_depth, ?C_STALL_DEPTH, counter,
        "Placement passes stopped by prefetch_max_depth"},
    {remote_reader_prefetch_stall_fetch_budget, ?C_STALL_FETCH_BUDGET, counter,
        "Placement passes stopped by the cap on what may be committed"},
    {remote_reader_referenced_fragment_missing, ?C_REFERENCED_FRAGMENT_MISSING, counter,
        "Remote readers stopped because a fragment the manifest references is missing"},
    {remote_reader_prefetch_stall_buffer, ?C_STALL_BUFFER, counter,
        "Placement passes stopped by the memory ceiling: the consumer is far behind"},
    {remote_reader_prefetch_stall_reach, ?C_STALL_REACH, counter,
        "Placement passes with budget left but nothing to ask for: the manifest or "
        "the look-ahead horizon ran out, which no budget would fix"},
    {remote_reader_prefetch_stall_peek_failed, ?C_STALL_PEEK_FAILED, counter,
        "Placement passes with budget left but a failed group fetch blocking the look-ahead"},
    %% Each byte budget with what is held against it. Published split rather than
    %% summed: a total pinned at its ceiling says nothing about which side is
    %% using it, and a buffer quietly taking the fetch side's share looks
    %% identical to a reader that is simply busy.
    {remote_reader_fetch_ceiling_bytes, ?C_FETCH_CEILING, gauge,
        "Bytes the remote reader may currently have committed to fetching"},
    {remote_reader_committed_bytes, ?C_COMMITTED, gauge,
        "Bytes the remote reader has committed to fetching and not yet received"},
    {remote_reader_memory_ceiling_bytes, ?C_MEMORY_CEILING, gauge,
        "Bytes the remote reader may currently hold in total, buffered and in flight"},
    {remote_reader_buffered_bytes, ?C_BUFFERED, gauge,
        "Bytes the remote reader holds that the consumer has not read"}
]).
%% The length of a sample: how often the shell closes one and hands it to
%% the core to measure a fetch rate over.
%%
%% The core has no clock, so this is where time enters it. Long enough that a
%% single slow response does not decide a sample, and short enough that a reader
%% converges within a consumer's first seconds rather than its first minute.
-define(TUNE_INTERVAL_MS, 200).

-type hint() :: chunk_boundary | within_chunk.
-export_type([hint/0]).

%% A read request from the log reader.
-record(read, {
    offset :: rabbitmq_stream_s3:byte_offset(),
    bytes :: pos_integer(),
    hint :: hint()
}).

-record(state, {
    stream :: stream_id(),
    cfg :: #cfg{},
    core :: rabbitmq_stream_s3_remote_reader_core:state(),
    reader_ref :: reference(),
    %% Pending caller (at most one).
    from :: gen_server:from() | undefined,
    %% The pending read's hint and position. A `chunk_boundary' read returns a
    %% chunk header.
    hint :: {hint(), rabbitmq_stream_s3:byte_offset()} | undefined,
    %% The epoch and ID of the last chunk whose header this reader served. A
    %% refreshed manifest is only followed if this chunk is on its timeline.
    last :: {rabbitmq_stream_s3:epoch(), rabbitmq_stream_s3:offset()} | undefined,
    %% Timer that fires deadline_expired if the pending read is not served in time.
    deadline_timer :: reference() | undefined,
    %% Token tagging the current deadline timer's message. cancel_timer cannot
    %% remove an already-fired message, so a deadline_expired carrying a stale
    %% token (its read was served, or superseded by a newer read) is ignored.
    deadline_token :: reference() | undefined,
    %% Maps the backend's request id to the core's. Keyed by the backend id
    %% because that is what arriving frames carry; the core knows the same
    %% request by the id it minted for it, which is what its events carry back.
    %% The fragment travels alongside for the 404 path, which is about the
    %% object rather than the request.
    requests = #{} :: #{
        rabbitmq_stream_s3_api:async_req() => {
            rabbitmq_stream_s3_remote_reader_core:request_id(),
            rabbitmq_stream_s3:offset(),
            rabbitmq_stream_s3_api:async_state()
        }
    },
    %% Cancelled request refs (gun may still deliver frames).
    cancelled = #{} :: #{rabbitmq_stream_s3_api:async_req() => ok},
    %% The timer and token of the retry armed for each backoff kind. The handle
    %% is what `cancel_timers` cancels; the token is what identifies the round,
    %% and the kind is not enough on its own. cancel_timer cannot remove an
    %% already-queued message, so a timer that fired just before it was
    %% cancelled still arrives - and by then its kind can be armed again for a
    %% different round, because the batch that cancelled the timers arms it (an
    %% iterator refresh whose `start_request` effects fail does exactly that).
    %% Acting on the stale message would release the new round's ranges on a
    %% delay that round never earned.
    retry_timers = #{} :: #{
        rabbitmq_stream_s3_remote_reader_core:backoff() => {reference(), reference()}
    },
    %% Set to true when the core emits `stop`.
    stopping = false :: boolean(),
    %% When the current tuning sample opened, in monotonic micros. The core is
    %% handed the elapsed time rather than reading a clock of its own, and it is
    %% measured here rather than assumed from `?TUNE_INTERVAL_MS`: a busy reader
    %% is exactly the one whose timers land late, and it is also the one whose
    %% rate the tuner is trying to read.
    sample_at :: integer() | undefined,
    %% What this reader last published to each per-reader gauge, by counter
    %% index. Every one of them is node-wide, so each is kept by adding this
    %% reader's delta rather than writing its value - a plain write would make
    %% the gauge mean "whichever reader ticked last", which on a node with
    %% several consumers is not a number about anything. Summed across readers
    %% they are the node's figures: what it is aiming for, what it is achieving,
    %% and what it is allowed to hold.
    %%
    %% Held in one map rather than a field each because publishing and releasing
    %% are two sites that have to agree about the same set: a gauge added to the
    %% tick and forgotten in `terminate/2` leaves a node that has churned through
    %% consumers reporting a value no reader is holding, and nothing about the
    %% number itself would say so.
    published = #{} :: #{pos_integer() => non_neg_integer()}
}).

%% API
-export([
    start/1,
    stop/1,
    read/4,
    read/5,
    read_iodata/4,
    read_iodata/5,
    set_last/2,
    init_counters/0,
    prefetch_sizing/0
]).

%% gen_server
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    format_status/1
]).

%%----------------------------------------------------------------------------
%% API
%%----------------------------------------------------------------------------

-spec init_counters() -> ok.
init_counters() ->
    Cnt = seshat:new(rabbitmq_stream_s3, ?MODULE, ?COUNTERS, #{module => ?MODULE}),
    persistent_term:put(?COUNTER_KEY, Cnt),
    ok.

%% The sizing a reader starts with. `max_memory` is clamped to two requests here
%% rather than at each use, so no caller has to handle a bound whose fetching
%% half is below one request.
-spec prefetch_sizing() -> {pos_integer(), pos_integer()}.
prefetch_sizing() ->
    RequestSize = rabbitmq_stream_s3_config:prefetch_request_size(),
    {RequestSize, max(2 * RequestSize, rabbitmq_stream_s3_config:prefetch_max_memory())}.

start(Config) ->
    gen_server:start(?MODULE, Config, []).

%% Asynchronous, fire-and-forget stop. The reader also monitors its consumer and
%% stops on its own when the consumer exits; this reclaims it eagerly instead of
%% leaving it to linger for the consumer's lifetime. Called from two places, and
%% the second is the one that matters: a `become_local` transition, and
%% `log_reader:close/1`, since a caller may close one reader and open another
%% while the consumer it belongs to is still running.
stop(Pid) ->
    gen_server:cast(Pid, stop).

%% The last chunk the consumer read through an earlier remote reader, which
%% this one checks refreshed manifests against until it serves a header itself.
set_last(Pid, Last) ->
    gen_server:cast(Pid, {set_last, Last}).

%% The deadline a pending read is given before it is answered `{error, timeout}`.
%% Fixed, it silently caps how large a chunk the remote tier can serve: a read
%% cannot complete faster than the tier can deliver the bytes it asked for, so
%% past that cap every attempt expires. The log reader's retries do not rescue
%% it either - a retry resumes from what the core still has buffered, but the
%% bytes the read is waiting for are by definition the ones that did not arrive
%% in time, so each attempt meets the same wall and after
%% `?READ_RETRY_ATTEMPTS` the read fails for good. Chunks are one writer batch
%% and are bounded by message count rather than by bytes, and a chunk larger
%% than `fragment_target_size` simply becomes an oversized single-chunk
%% fragment, so the cap is reachable by ordinary publishing.
%%
%% So the budget scales with what the read needs fetched. `Offset` counts too,
%% as an upper bound on that rather than a tight one: a consumer that attaches
%% mid-fragment starts with nothing buffered, and a read is served as soon as
%% its bytes arrive, so an over-estimate costs headroom and nothing else.
-define(PENDING_READ_DEADLINE_MS, 40_000).
%% A deliberately pessimistic floor on tier throughput: 10 kB/ms is 10 MB/s,
%% against ~40 MB/s for a single connection and several pipelined. The margin
%% is for a slow tier; it still bounds how long a genuinely stuck read holds
%% its caller, since the term is linear in bytes actually asked for.
-define(DEADLINE_BYTES_PER_MS, 10_000).
%% The gen_server:call timeout must exceed the internal deadline so the deadline
%% always fires first and replies {error, timeout} to the caller. This avoids
%% overlapping reads (caller times out, new read arrives while from is still
%% set) which require unsafe buffer resets. `read/4` runs in the caller and has
%% no access to the server's config, so the base is a constant on both sides
%% rather than an option: a configurable base could be raised past the caller's
%% timeout and invert the ordering.
-define(READ_TIMEOUT_MARGIN_MS, 5_000).

%% How long the look-ahead will wait for a connection before giving up on a
%% group fetch and letting the core retry it. Short because the wait is spent
%% inside the reader process, which is meanwhile serving reads, and because a
%% saturated pool is what the wait discovers - the core's pool clock is the
%% cheaper place to wait for that to clear. The same figure a range GET's own
%% checkout uses, for the same reason.
-define(LOOK_AHEAD_GROUP_TIMEOUT_MS, 100).

%% Reads come back as iodata: the reader holds its window as the blocks S3
%% delivered, and a range spanning two of them is a list of two rather than a
%% copy of the range. `read/4,5` flattens that for callers that need a single
%% binary to slice - which is what the chunk-iterator path does, record by
%% record - and `read_iodata/4,5` is for the callers that do not: the
%% high-throughput send path puts the result straight into an iolist for the
%% socket, so flattening it first is a copy of every byte for nothing.
%%
%% The flattening happens here, in the caller, rather than in the reader: the
%% blocks cross the process boundary as refc binaries either way, so this only
%% moves the copy off the reader, which is a data pipe shared by nothing else.
read(Server, Offset, Bytes, Hint) ->
    flatten(read_iodata(Server, Offset, Bytes, Hint)).

read_iodata(Server, Offset, Bytes, Hint) ->
    Timeout = read_deadline_ms(Offset, Bytes, ?PENDING_READ_DEADLINE_MS) + ?READ_TIMEOUT_MARGIN_MS,
    read_iodata(Server, Offset, Bytes, Hint, Timeout).

flatten({ok, IoData}) -> {ok, iolist_to_binary(IoData)};
flatten(Other) -> Other.

%% The deadline for a read, and the basis for its caller's call timeout. Both
%% derive from this so the ordering between them holds at every read size.
read_deadline_ms(Offset, Bytes, BaseMs) ->
    ToFetch = max(0, Offset + Bytes - ?SEGMENT_HEADER_B),
    BaseMs + ToFetch div ?DEADLINE_BYTES_PER_MS.

read(Server, Offset, Bytes, Hint, Timeout) ->
    flatten(read_iodata(Server, Offset, Bytes, Hint, Timeout)).

read_iodata(Server, Offset, Bytes, Hint, Timeout) ->
    T0 = erlang:monotonic_time(),
    Result =
        try
            gen_server:call(Server, #read{offset = Offset, bytes = Bytes, hint = Hint}, Timeout)
        catch
            exit:{timeout, _} ->
                {error, timeout};
            exit:Reason ->
                %% The reader gen_server crashed or is already gone (noproc).
                %% Surface a clean error so the caller can restart it, instead
                %% of the exit propagating into and crashing the consumer
                %% connection (which may serve many other subscriptions).
                {error, {remote_reader_down, Reason}}
        end,
    Duration = rabbitmq_stream_s3_util:elapsed_ms(T0),
    counters:add(counter(), ?C_READ_DURATION_MS, Duration),
    counters:add(counter(), ?C_READ, 1),
    Result.

%%----------------------------------------------------------------------------
%% gen_server callbacks
%%----------------------------------------------------------------------------

init(
    #{
        reader := Reader,
        stream := StreamId,
        location := #remote_location{
            position = Pos,
            fragment_ref = FragRef,
            iterator = Iterator
        }
    } = Config
) ->
    logger:set_process_metadata(#{domain => ?RMQLOG_DOMAIN_STREAM_S3}),
    Opts = maps:get(opts, Config, #{}),
    Cfg = build_cfg(Opts),
    {Core0, Effects} = rabbitmq_stream_s3_remote_reader_core:init(
        StreamId, FragRef, Pos, look_ahead_iterator(StreamId, Iterator), Opts
    ),
    State0 = #state{
        stream = StreamId,
        cfg = Cfg,
        core = Core0,
        reader_ref = erlang:monitor(process, Reader),
        sample_at = erlang:monotonic_time(microsecond)
    },
    %% Armed whether or not the search is on. A pinned reader's target never
    %% moves, but the rates and the byte budgets do, and those are what an
    %% operator measuring a pinned reader is looking at.
    _ = erlang:send_after(?TUNE_INTERVAL_MS, self(), tune_tick),
    State1 = publish_gauges(Core0, State0),
    State = execute_effects(Effects, State1),
    {ok, State}.

handle_call(
    #read{offset = Offset, bytes = Bytes, hint = Hint},
    From,
    #state{core = Core0} = State0
) ->
    ?assertEqual(undefined, State0#state.from),
    {Core1, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        Core0, {read, Offset, Bytes, Hint}
    ),
    Token = make_ref(),
    Deadline = read_deadline_ms(Offset, Bytes, ?PENDING_READ_DEADLINE_MS),
    Timer = erlang:send_after(Deadline, self(), {deadline_expired, Token}),
    State1 = State0#state{
        core = Core1,
        from = From,
        hint = {Hint, Offset},
        deadline_timer = Timer,
        deadline_token = Token
    },
    State = execute_effects(Effects, State1),
    maybe_stop(State);
handle_call(Request, From, State) ->
    {stop, {unknown_call, From, Request}, State}.

handle_cast(stop, State) ->
    {stop, normal, State};
handle_cast({set_last, Last}, #state{last = undefined} = State) ->
    {noreply, State#state{last = Last}};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({'DOWN', MRef, process, _Pid, _Reason}, #state{reader_ref = MRef} = State) ->
    {stop, normal, State};
handle_info(
    {retry_requests, Kind, Token},
    #state{stream = StreamId, core = Core0, retry_timers = Timers} = State0
) ->
    case Timers of
        #{Kind := {_Timer, Token}} ->
            ?LOG_DEBUG(
                "remote_reader ~ts retry_requests firing for stream ~ts",
                [Kind, StreamId]
            ),
            {Core1, Effects} = rabbitmq_stream_s3_remote_reader_core:step(Core0, {retry, Kind}),
            State = execute_effects(
                Effects, State0#state{core = Core1, retry_timers = maps:remove(Kind, Timers)}
            ),
            maybe_stop(State);
        _ ->
            %% A retry timer that was cancelled after it had already fired (a
            %% read deadline expired, or the iterator was refreshed - both
            %% disown either backoff). cancel_timer cannot remove a queued
            %% message, so it is dropped here instead. The token is what makes
            %% that decidable: the same batch that cancels the timers can arm a
            %% fresh one for the same kind, so a guard on the kind alone would
            %% mistake the stale message for the new round's own and release
            %% that round's ranges before their delay had elapsed.
            {noreply, State0}
    end;
handle_info(
    {deadline_expired, Token},
    #state{deadline_token = Token, stream = StreamId, core = Core0} = State0
) ->
    ?LOG_DEBUG(
        "remote_reader deadline_expired for stream ~ts"
        " (requests_in_flight=~b)",
        [StreamId, map_size(State0#state.requests)]
    ),
    %% Cancel in-flight S3 requests so they don't feed stale data into the
    %% reset buffer after the core clears it.
    State1 = cancel_all_requests(State0),
    {Core1, Effects} = rabbitmq_stream_s3_remote_reader_core:step(Core0, deadline_expired),
    State = execute_effects(
        Effects, State1#state{core = Core1, deadline_timer = undefined, deadline_token = undefined}
    ),
    maybe_stop(State);
handle_info({deadline_expired, _StaleToken}, State) ->
    %% A deadline timer that fired after its read was served, or that belongs to
    %% a read since superseded by a newer one. cancel_timer cannot remove an
    %% already-queued message, so ignore the stale token rather than reset a
    %% newer read's buffer and cancel its in-flight requests.
    {noreply, State};
handle_info(tune_tick, #state{core = Core0, sample_at = SampleAt} = State0) ->
    %% Closes the core's measurement sample and opens the next. Unconditional and
    %% untokened, unlike the retry timers: it carries no decision, so a tick that
    %% arrives late or twice costs a sample's accuracy rather than correctness -
    %% the elapsed time it carries is measured, so a late one is simply a longer
    %% sample. A reader that has nothing in flight ticks over zero bytes.
    Now = erlang:monotonic_time(microsecond),
    {Core1, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        Core0, {tune_tick, Now - SampleAt}
    ),
    _ = erlang:send_after(?TUNE_INTERVAL_MS, self(), tune_tick),
    State1 = publish_gauges(Core1, State0#state{core = Core1, sample_at = Now}),
    State = execute_effects(Effects, State1),
    maybe_stop(State);
handle_info(Msg, #state{requests = Requests0, cancelled = Cancelled0} = State0) ->
    AsyncStates = #{Req => AsyncState || Req := {_, _, AsyncState} <- Requests0},
    case rabbitmq_stream_s3_api:match_async(Msg, AsyncStates, Cancelled0) of
        {ok, RequestId} ->
            handle_async_response(Msg, RequestId, State0);
        {cancelled, Ref, Final} ->
            Cancelled =
                case Final of
                    final -> maps:remove(Ref, Cancelled0);
                    more -> Cancelled0
                end,
            {noreply, State0#state{cancelled = Cancelled}};
        error ->
            ?LOG_DEBUG("remote_reader_shell received unexpected message: ~W", [Msg, 10]),
            {noreply, State0}
    end.

terminate(_Reason, State) ->
    _ = cancel_all_requests(State),
    release_gauges(State),
    ok.

%% This reader's contribution to each node-wide gauge, brought up to date in one
%% place so that adding a gauge is one line here rather than one line at each of
%% the sites that publish and the one that gives it back.
publish_gauges(Core, #state{published = Published0} = State) ->
    Values = [
        {?C_INFLIGHT_TARGET, rabbitmq_stream_s3_remote_reader_core:inflight_target(Core)},
        %% A sample the core declined to read (an idle tick, or the first one)
        %% leaves the rate `undefined`. Published as zero, which is what it
        %% measured.
        {?C_FETCH_RATE, measured(rabbitmq_stream_s3_remote_reader_core:fetch_rate(Core))},
        {?C_SERVE_RATE, measured(rabbitmq_stream_s3_remote_reader_core:serve_rate(Core))},
        {?C_FETCH_CEILING, rabbitmq_stream_s3_remote_reader_core:fetch_ceiling(Core)},
        {?C_MEMORY_CEILING, rabbitmq_stream_s3_remote_reader_core:memory_ceiling(Core)},
        {?C_COMMITTED, rabbitmq_stream_s3_remote_reader_core:committed(Core)},
        {?C_BUFFERED, rabbitmq_stream_s3_remote_reader_core:buffered(Core)}
    ],
    Published = lists:foldl(
        fun({Ix, Value}, Acc) ->
            counters:add(counter(), Ix, Value - maps:get(Ix, Acc, 0)),
            Acc#{Ix => Value}
        end,
        Published0,
        Values
    ),
    State#state{published = Published}.

%% Give the node-wide gauges back what this reader was holding. Without this a
%% node that has churned through consumers reads as aiming for a concurrency no
%% reader is asking for, at a rate nobody is achieving.
release_gauges(#state{published = Published}) ->
    maps:foreach(fun(Ix, Value) -> counters:sub(counter(), Ix, Value) end, Published).

%% An unread sample is zero bytes per second, which is what it measured.
measured(undefined) -> 0;
measured(Rate) -> Rate.

format_status(#{state := #state{stream = StreamId, core = Core, from = From}} = Status) ->
    Status#{
        state := #{
            stream => StreamId,
            pending_caller => From =/= undefined,
            core => rabbitmq_stream_s3_remote_reader_core:pending(Core)
        }
    }.

%%----------------------------------------------------------------------------
%% Internal: async response handling
%%----------------------------------------------------------------------------

handle_async_response(
    Msg, RequestId, #state{requests = Requests0, cancelled = Cancelled0} = State0
) ->
    %% Find the range this request was issued for.
    #{RequestId := {Id, FragOffset, AsyncState0}} = Requests0,
    case rabbitmq_stream_s3_api:handle_async(Msg, RequestId, AsyncState0) of
        ignore ->
            {noreply, State0};
        {continue, AsyncState} ->
            Requests = Requests0#{RequestId := {Id, FragOffset, AsyncState}},
            {noreply, State0#state{requests = Requests}};
        {data, Data, Result} ->
            {Requests, DoneOrContinue} =
                case Result of
                    done ->
                        counters:sub(counter(), ?C_REQUESTS_IN_FLIGHT, 1),
                        {maps:remove(RequestId, Requests0), done};
                    AsyncState ->
                        {Requests0#{RequestId := {Id, FragOffset, AsyncState}}, continue}
                end,
            step_and_execute(
                {data, Id, Data, DoneOrContinue},
                State0#state{requests = Requests}
            );
        {done, ok} ->
            %% Empty 200 on range GET. Treat as transient error.
            counters:sub(counter(), ?C_REQUESTS_IN_FLIGHT, 1),
            Requests = maps:remove(RequestId, Requests0),
            step_and_execute(
                {request_error, Id, FragOffset, timeout},
                State0#state{requests = Requests}
            );
        {done, {error, Reason}} ->
            counters:sub(counter(), ?C_REQUESTS_IN_FLIGHT, 1),
            Requests = maps:remove(RequestId, Requests0),
            step_and_execute(
                {request_error, Id, FragOffset, Reason},
                State0#state{requests = Requests}
            );
        {done_cancel, {error, Reason}} ->
            counters:sub(counter(), ?C_REQUESTS_IN_FLIGHT, 1),
            Requests = maps:remove(RequestId, Requests0),
            Cancelled = Cancelled0#{RequestId => ok},
            step_and_execute(
                {request_error, Id, FragOffset, Reason},
                State0#state{requests = Requests, cancelled = Cancelled}
            )
    end.

step_and_execute(Event, #state{core = Core0} = State0) ->
    {Core, Effects} = rabbitmq_stream_s3_remote_reader_core:step(Core0, Event),
    State = execute_effects(Effects, State0#state{core = Core}),
    maybe_stop(State).

%%----------------------------------------------------------------------------
%% Internal: effect execution loop
%%----------------------------------------------------------------------------

%% The connection pool hands out connections with a 100ms checkout timeout, so
%% executing a batch of start_request effects against a saturated pool would
%% block this process for 100ms per request while the caller's read deadline
%% burns. Once one checkout has come back saturated the rest of the batch is
%% reported to the core without being attempted, capping the cost of a
%% saturated pool at one checkout timeout per batch. The kind the first
%% checkout came back with is what the rest are reported as: the two differ in
%% what the core makes of them, and a batch that ends on an exhausted pool did
%% not stop being exhausted for the ranges behind the first one.
execute_effects(Effects, State) ->
    {State1, _PoolBusy} = execute_effects(Effects, false, State),
    State1.

execute_effects([], PoolBusy, State) ->
    {State, PoolBusy};
execute_effects([Effect | Rest], PoolBusy0, State0) ->
    {State, PoolBusy} = execute_effect(Effect, PoolBusy0, State0),
    execute_effects(Rest, PoolBusy, State).

execute_effect(
    {reply, Result},
    PoolBusy,
    #state{stream = StreamId, from = From, deadline_timer = Timer} = State
) when
    From =/= undefined
->
    case Result of
        {ok, _} ->
            ok;
        {error, Reason} ->
            ?LOG_DEBUG(
                "remote_reader replying {error, ~p} for stream ~ts",
                [Reason, StreamId]
            );
        Other ->
            ?LOG_DEBUG(
                "remote_reader replying ~p for stream ~ts",
                [Other, StreamId]
            )
    end,
    cancel_deadline_timer(Timer),
    gen_server:reply(From, Result),
    {
        State#state{
            from = undefined,
            hint = undefined,
            last = served_chunk(Result, State),
            deadline_timer = undefined,
            deadline_token = undefined
        },
        PoolBusy
    };
execute_effect({reply, _Result}, PoolBusy, State) ->
    {State, PoolBusy};
execute_effect({observe, hit}, PoolBusy, State) ->
    counters:add(counter(), ?C_BUFFER_HIT, 1),
    {State, PoolBusy};
execute_effect({observe, miss}, PoolBusy, State) ->
    counters:add(counter(), ?C_BUFFER_MISS, 1),
    {State, PoolBusy};
execute_effect({observe, fragment_transition}, PoolBusy, State) ->
    counters:add(counter(), ?C_FRAGMENT_TRANSITION, 1),
    {State, PoolBusy};
execute_effect({observe, {stall, Reason}}, PoolBusy, State) ->
    counters:add(counter(), stall_counter(Reason), 1),
    {State, PoolBusy};
execute_effect(
    {start_request, Id, Key, {RangeStart, _} = Range, FragOffset},
    false,
    #state{
        stream = StreamId, cfg = #cfg{request_timeout_ms = Timeout}, requests = Requests0
    } = State
) ->
    case rabbitmq_stream_s3_api:get_range_async(Key, Range, #{timeout => Timeout}) of
        {ok, RequestId, AsyncState} ->
            counters:add(counter(), ?C_REQUESTS_IN_FLIGHT, 1),
            counters:add(counter(), ?C_TOTAL_REQUESTS, 1),
            Requests = Requests0#{RequestId => {Id, FragOffset, AsyncState}},
            {State#state{requests = Requests}, false};
        {error, Saturation} when Saturation =:= pool_busy; Saturation =:= pool_exhausted ->
            ?LOG_DEBUG(
                "remote_reader start_request: ~s key=~ts frag=~b pos=~b",
                [Saturation, Key, FragOffset, RangeStart]
            ),
            report_saturation(Id, FragOffset, Saturation, State);
        {error, Reason} ->
            %% The request never reached the pool: credentials could not be
            %% obtained or the region could not be resolved, so signing failed.
            %% Both are transient and node-local, and neither says anything
            %% about the object, so report it as a connection error and let the
            %% core put the range back with its usual backoff. Crashing here
            %% instead (this clause used to be absent) took the reader down on
            %% an IMDS blip and failed the consumer's read outright.
            ?LOG_WARNING(
                "remote_reader could not start a request for stream ~ts "
                "(key=~ts frag=~b pos=~b): ~0p",
                [StreamId, Key, FragOffset, RangeStart, Reason]
            ),
            report_request_error(Id, FragOffset, connection_error, false, State)
    end;
execute_effect({start_request, Id, _Key, _Range, FragOffset}, Saturation, State) when
    Saturation =/= false
->
    %% A checkout in this batch has already timed out; do not spend another
    %% timeout finding out the pool is still saturated.
    report_saturation(Id, FragOffset, Saturation, State);
execute_effect({cancel_request, Id}, PoolBusy, State) ->
    {cancel_request(Id, State), PoolBusy};
execute_effect({cancel_requests, all}, PoolBusy, State) ->
    {cancel_all_requests(State), PoolBusy};
execute_effect(
    {set_timer, Kind, DelayMs}, PoolBusy, #state{stream = StreamId, retry_timers = Timers} = State
) ->
    ?LOG_DEBUG(
        "remote_reader scheduling ~ts retry in ~bms for stream ~ts",
        [Kind, DelayMs, StreamId]
    ),
    Token = make_ref(),
    Timer = erlang:send_after(DelayMs, self(), {retry_requests, Kind, Token}),
    {State#state{retry_timers = Timers#{Kind => {Timer, Token}}}, PoolBusy};
execute_effect({cancel_timers, all}, PoolBusy, #state{retry_timers = Timers} = State) ->
    maps:foreach(fun(_Kind, {Timer, _Token}) -> cancel_retry_timer(Timer) end, Timers),
    {State#state{retry_timers = #{}}, PoolBusy};
execute_effect(
    {refresh_iterator, NotFound},
    PoolBusy,
    #state{stream = StreamId, core = Core0, last = Last} = State0
) ->
    %% Cancel in-flight requests. The core will reinitialize at a new fragment.
    State1 = cancel_all_requests(State0),
    %% Synchronous local lookup. Rebuild iterator past the 404'd offset.
    case refresh_iterator(StreamId, NotFound, Last) of
        {missing, #fragment_ref{offset = Offset} = Ref} ->
            %% The manifest still references the fragment that is missing, so
            %% it is lost, not removed by retention. Skipping it would deliver
            %% a gap.
            counters:add(counter(), ?C_REFERENCED_FRAGMENT_MISSING, 1),
            Key = rabbitmq_stream_s3:ref_key(StreamId, Ref),
            ?LOG_WARNING(
                "remote_reader for stream ~ts stopping: fragment ~ts at offset ~b is "
                "missing from the remote tier and the manifest still references it",
                [StreamId, Key, Offset]
            ),
            {State2, _} = execute_effect({cancel_timers, all}, PoolBusy, State1),
            {State3, _} = execute_effect(
                {reply, {error, {fragment_missing, StreamId, Key}}}, PoolBusy, State2
            ),
            {State3#state{stopping = true}, PoolBusy};
        {timeline_changed, Epochs} ->
            %% The manifest no longer holds the chunks this reader delivered:
            %% a new leader cut or discarded them. Continuing would deliver
            %% chunks of another timeline after them.
            ?LOG_WARNING(
                "remote_reader for stream ~ts stopping: the last chunk it delivered ~w "
                "is not on the timeline of the refreshed manifest (epochs ~w)",
                [StreamId, Last, Epochs]
            ),
            {State2, _} = execute_effect(
                {cancel_timers, all}, PoolBusy, State1
            ),
            {State3, _} = execute_effect(
                {reply, {error, {timeline_changed, StreamId, Last}}}, PoolBusy, State2
            ),
            {State3#state{stopping = true}, PoolBusy};
        Result ->
            {Core1, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
                Core0, {iterator_refreshed, Result}
            ),
            execute_effects(Effects, PoolBusy, State1#state{core = Core1})
    end;
execute_effect({fatal_error, Reason}, PoolBusy, #state{stream = StreamId} = State) ->
    counters:add(counter(), ?C_FATAL_ERRORS, 1),
    ?LOG_WARNING(
        "remote_reader for stream ~ts stopping on non-retryable S3 error: ~tp",
        [StreamId, Reason]
    ),
    {State, PoolBusy};
execute_effect(stop, PoolBusy, State) ->
    {State#state{stopping = true}, PoolBusy}.

stall_counter(target) -> ?C_STALL_TARGET;
stall_counter(depth) -> ?C_STALL_DEPTH;
stall_counter(fetch_budget) -> ?C_STALL_FETCH_BUDGET;
stall_counter(buffer) -> ?C_STALL_BUFFER;
stall_counter(reach) -> ?C_STALL_REACH;
stall_counter(peek_failed) -> ?C_STALL_PEEK_FAILED.

%% Both kinds wait on the pool clock; they differ in what the core makes of
%% them. See the core's `note_contention/2`. The kind is also what the rest of
%% the batch is reported as, so it is carried rather than flattened to a flag.
report_saturation(Id, FragOffset, Saturation, State) ->
    report_request_error(Id, FragOffset, Saturation, Saturation, State).

%% Tell the core that a range the shell was asked to start never got off the
%% ground. An error step can ask for requests to be started (a range that owed
%% nothing frees a depth slot for the next one), so the nested effects run with
%% the batch's saturation carried through: a saturated pool passes the kind it
%% saw, which turns any nested start into another report rather than another
%% checkout.
%%
%% `Saturation` has to be what the shell actually saw. A start that failed
%% before the pool was reached (credentials, region) is not evidence the pool is
%% busy, and reporting a nested range as saturated on that path would grow
%% `pool_busy_delay` and park the range on a clock measuring something else.
%%
%% Recursion is bounded at one level either way. The nested range is in flight
%% by the time it is reported, so the core requeues it - `fail_range/3` takes the
%% `{ok, _}` branch, which only arms a timer - rather than freeing another slot.
%%
%% The flag the nested effects end on is what this returns, so it reaches the
%% rest of the outer batch. Only the nested run can raise it: a start that
%% failed before the pool was reached enters with `false`, and if one of the
%% requests it went on to start then found the pool saturated, discarding that
%% would leave the outer batch spending a 100ms checkout on each of its
%% remaining ranges - the cost the short-circuit exists to cap.
report_request_error(Id, FragOffset, Reason, Saturation, #state{core = Core0} = State) ->
    {Core, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        Core0, {request_error, Id, FragOffset, Reason}
    ),
    execute_effects(Effects, Saturation, State#state{core = Core}).

%% The epoch and ID of the chunk whose header a `chunk_boundary' read returned,
%% or the last one if the read returned something else.
served_chunk({ok, Data}, #state{hint = {chunk_boundary, Position}, last = Last}) ->
    case iolist_size(Data) >= ?CHUNK_HEADER_B of
        true ->
            <<Header:?CHUNK_HEADER_B/binary, _/binary>> = iolist_to_binary(Data),
            case osiris_log:parse_header(Header, Position) of
                {ok, #{epoch := Epoch, chunk_id := ChunkId}} -> {Epoch, ChunkId};
                _ -> Last
            end;
        false ->
            Last
    end;
served_chunk(_Result, #state{last = Last}) ->
    Last.

%% Rebuild the fragment iterator from the manifest cache, advancing past
%% the given offset, or the given fragment (known to be 404). The refreshed
%% manifest is only followed if the last chunk this reader served is on its
%% timeline.
refresh_iterator(StreamId, NotFound, Last) ->
    refresh_iterator(StreamId, NotFound, Last, ?MISSING_RECHECKS).

%% A fragment the cached manifest still references can have been deleted by a
%% commit this node's cache has not applied yet, such as retention on the
%% writer's node. The fragment is reported missing only once the cache is at
%% the committed revision, or after waiting for it.
refresh_iterator(StreamId, NotFound, Last, Rechecks) ->
    case refresh_iterator0(StreamId, NotFound, Last) of
        {missing, Ref, CachedRevision, Skipped} ->
            case rabbitmq_stream_s3_db:get_consistent(StreamId) of
                {ok, #{revision := Committed}} when Committed =< CachedRevision ->
                    {missing, Ref};
                _ when Rechecks > 0 ->
                    timer:sleep(?MISSING_RECHECK_MS),
                    refresh_iterator(StreamId, NotFound, Last, Rechecks - 1);
                Unconfirmed ->
                    %% The cache did not catch up, or the committed revision
                    %% could not be read: the loss is not confirmed, and the
                    %% fragment is skipped as retention's would be.
                    ?LOG_WARNING(
                        "remote_reader for stream ~ts: fragment at offset ~b is missing and "
                        "the cached manifest references it, but the manifest cache is not "
                        "known to be current (~p); skipping it",
                        [StreamId, Ref#fragment_ref.offset, Unconfirmed]
                    ),
                    Skipped
            end;
        Result ->
            Result
    end.

refresh_iterator0(StreamId, NotFound, Last) ->
    NotFoundOffset = not_found_offset(NotFound),
    %% A resolved row is never downgraded, so an unresolved (pending, or
    %% missing entirely) row mid-read means the row was released: the member
    %% is going down and this reader is about to die with it. end_of_manifest
    %% hands off to the local tier, whose own teardown handles the rest.
    Released = fun() ->
        ?LOG_DEBUG(
            "refresh_iterator for stream '~ts': not_found_offset=~b"
            " manifest unavailable, result=end_of_manifest",
            [StreamId, NotFoundOffset]
        ),
        end_of_manifest
    end,
    rabbitmq_stream_s3_manifest_replica:with_manifest(StreamId, #{
        resolved => fun
            (#manifest{epochs = Epochs} = Manifest) when Last =/= undefined ->
                case rabbitmq_stream_s3_timeline:on_timeline(Last, Epochs) of
                    true -> refresh_iterator1(StreamId, NotFound, Manifest);
                    false -> {timeline_changed, Epochs}
                end;
            (Manifest) ->
                refresh_iterator1(StreamId, NotFound, Manifest)
        end,
        pending => Released
    }).

refresh_iterator1(
    StreamId,
    NotFound,
    #manifest{first_offset = First, next_offset = Next, revision = Revision} = Manifest
) ->
    NotFoundOffset = not_found_offset(NotFound),
    %% This refresh runs in the reader, so its walk is on the same critical path
    %% the look-ahead is, and the iterator it produces is the one the look-ahead
    %% then walks. Both want the probing fetch rather than the patient one.
    Iterator0 = rabbitmq_stream_s3_fragment_iterator:init(
        Manifest, NotFoundOffset, look_ahead_group_fun(StreamId)
    ),
    %% Advance past the 404'd fragment, unless the manifest still references
    %% it.
    First0 = rabbitmq_stream_s3_fragment_iterator:next(Iterator0),
    Iterator =
        case First0 of
            {ok, Ref, It} ->
                case skip_on_refresh(Ref, NotFound) of
                    true -> It;
                    false -> Iterator0
                end;
            _ ->
                Iterator0
        end,
    %% Check if there's anything after.
    Result =
        case {First0, rabbitmq_stream_s3_fragment_iterator:next(Iterator)} of
            {{ok, #fragment_ref{offset = O, uid = U} = MissingRef, _}, After} when
                is_record(NotFound, fragment_ref),
                O =:= NotFound#fragment_ref.offset,
                U =:= NotFound#fragment_ref.uid
            ->
                Skipped =
                    case After of
                        {ok, _, _} -> Iterator;
                        _ -> end_of_manifest
                    end,
                {missing, MissingRef, Revision, Skipped};
            {_, {ok, #fragment_ref{offset = NextOff}, _}} ->
                {iterator, NextOff};
            _ ->
                end_of_manifest
        end,
    ?LOG_DEBUG(
        "refresh_iterator for stream '~ts': not_found_offset=~b"
        " manifest_first=~b manifest_next=~b result=~p",
        [StreamId, NotFoundOffset, First, Next, Result]
    ),
    case Result of
        {iterator, _} -> Iterator;
        {missing, _, _, _} -> Result;
        end_of_manifest -> end_of_manifest
    end.

not_found_offset(#fragment_ref{offset = Offset}) -> Offset;
not_found_offset(Offset) -> Offset.

%% Whether the refreshed iterator's first fragment is the one to advance past.
%% Given the 404'd fragment itself, one at its offset with another UID is a new
%% fragment written there after a truncation, and is read.
skip_on_refresh(#fragment_ref{offset = O}, #fragment_ref{offset = NotFoundOffset}) when
    O < NotFoundOffset
->
    true;
skip_on_refresh(#fragment_ref{offset = O, uid = Uid}, #fragment_ref{offset = O, uid = Uid}) ->
    true;
skip_on_refresh(#fragment_ref{}, #fragment_ref{}) ->
    false;
skip_on_refresh(#fragment_ref{offset = O}, NotFoundOffset) ->
    O =< NotFoundOffset.

maybe_stop(#state{stopping = true} = State) ->
    {stop, normal, State};
maybe_stop(State) ->
    {noreply, State}.

build_cfg(Opts) ->
    #cfg{request_timeout_ms = maps:get(request_timeout_ms, Opts, 15_000)}.

%% Re-arm an iterator built elsewhere for the walking this process does with it.
%%
%% Offset resolution builds the iterator and hands it over inside the location,
%% with a group fetch that waits out a full checkout and retries twice - right
%% there, where the consumer's read is being set up and there is nothing else to
%% do with the time. From here the same walk is speculative and happens inside
%% the process that serves reads, so the same fetch would block a reader that
%% has work to do for as long as the pool stays saturated.
look_ahead_iterator(StreamId, Iterator) ->
    rabbitmq_stream_s3_fragment_iterator:with_get_group_fun(
        Iterator, look_ahead_group_fun(StreamId)
    ).

%% One attempt. A descent that cannot get a connection has learned what it
%% needed to: the core arms the pool clock and asks again, which is both cheaper
%% than waiting here and quicker to notice that the pool has freed up.
look_ahead_group_fun(StreamId) ->
    rabbitmq_stream_s3_group_store:get_group_fun(StreamId, #{
        timeout => ?LOOK_AHEAD_GROUP_TIMEOUT_MS, retries => 0
    }).

cancel_all_requests(#state{requests = Requests, cancelled = Cancelled0} = State) ->
    maps:foreach(
        fun(ReqId, {_CoreRequestId, _FragOffset, AsyncState}) ->
            rabbitmq_stream_s3_api:cancel_async(ReqId, AsyncState)
        end,
        Requests
    ),
    counters:sub(counter(), ?C_REQUESTS_IN_FLIGHT, map_size(Requests)),
    NewCancelled = maps:merge(Cancelled0, #{ReqId => ok || ReqId := _ <- Requests}),
    State#state{requests = #{}, cancelled = NewCancelled}.

%% Abandon one range. The core drops requests individually when a fragment it
%% no longer reads still has ranges outstanding; frames for them may still
%% arrive, so the id is remembered as cancelled and matched away.
cancel_request(Id, #state{requests = Requests} = State) ->
    Matching = [ReqId || ReqId := {ReqCoreId, _, _} <- Requests, ReqCoreId =:= Id],
    lists:foldl(fun cancel_request_id/2, State, Matching).

cancel_request_id(ReqId, #state{requests = Requests, cancelled = Cancelled} = State) ->
    #{ReqId := {_, _, AsyncState}} = Requests,
    rabbitmq_stream_s3_api:cancel_async(ReqId, AsyncState),
    counters:sub(counter(), ?C_REQUESTS_IN_FLIGHT, 1),
    State#state{
        requests = maps:remove(ReqId, Requests),
        cancelled = Cancelled#{ReqId => ok}
    }.

cancel_retry_timer(Timer) ->
    _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}]),
    ok.

cancel_deadline_timer(undefined) ->
    ok;
cancel_deadline_timer(Timer) ->
    _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}]),
    ok.

counter() ->
    persistent_term:get(?COUNTER_KEY).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

%% `seshat:new/4` sizes the array from the field count and rejects a spec whose
%% indexes are not exactly 1..N, so removing a counter without renumbering the
%% ones after it leaves a gap and `init_counters/0` raises. That happens during
%% plugin start, where it stops the broker booting, and no suite covers it: the
%% error is logged rather than fatal under the test harness.
counter_indexes_are_contiguous_test() ->
    Indexes = lists:sort([Ix || {_Name, Ix, _Kind, _Help} <- ?COUNTERS]),
    ?assertEqual(lists:seq(1, length(?COUNTERS)), Indexes).

%% A deadline_expired carrying a token that does not match the current read's
%% token (its read was already served, or it was superseded by a newer read)
%% must be ignored rather than reset a newer read's buffer and cancel its
%% in-flight requests. cancel_timer cannot remove an already-queued message.
stale_deadline_token_is_ignored_test() ->
    Stale = make_ref(),
    State = #state{deadline_token = make_ref()},
    ?assertEqual({noreply, State}, handle_info({deadline_expired, Stale}, State)),
    %% Also ignored when no read is pending (token undefined).
    State2 = #state{deadline_token = undefined},
    ?assertEqual({noreply, State2}, handle_info({deadline_expired, Stale}, State2)).

%% `cancel_timers` must leave no way for a cancelled retry to be acted on.
%% cancel_timer cannot remove a message that is already queued, so the timer map
%% is both the handle used to cancel and the record of which rounds may still
%% retry: a `retry_requests` whose token is not in it is stale.
cancel_timers_disarms_every_retry_timer_test() ->
    Token = make_ref(),
    Timer = erlang:send_after(60_000, self(), {retry_requests, fault, Token}),
    State = #state{retry_timers = #{fault => {Timer, Token}}},
    {State1, false} = execute_effect({cancel_timers, all}, false, State),
    ?assertEqual(#{}, State1#state.retry_timers),
    %% Even the message of a timer that had already fired is dropped. Acting on
    %% it would release the ranges of whatever backoff round is current, on a
    %% delay that round never earned.
    ?assertEqual({noreply, State1}, handle_info({retry_requests, fault, Token}, State1)).

%% Cancelling a kind's timer and arming a fresh one for it can happen in the
%% same effect batch: an iterator refresh emits `cancel_timers` followed by the
%% new fragment's `start_request` effects, and one of those failing arms the
%% kind again. A message from the cancelled timer then arrives with its kind
%% back in the map, so the kind alone cannot say whether it is stale - the token
%% can, and must, or the new round's ranges go back on the wire immediately.
stale_retry_token_is_ignored_while_the_kind_is_rearmed_test() ->
    Cancelled = make_ref(),
    State = #state{
        retry_timers = #{fault => {erlang:send_after(60_000, self(), ignored), make_ref()}}
    },
    ?assertEqual({noreply, State}, handle_info({retry_requests, fault, Cancelled}, State)),
    ?assert(is_map_key(fault, State#state.retry_timers)).

%% One kind's timer must not stand in for the other's: cancelling `fault` leaves
%% a live `pool_busy` timer that is still honoured.
stale_retry_is_ignored_per_kind_test() ->
    PoolBusy = {erlang:send_after(60_000, self(), ignored), make_ref()},
    State = #state{retry_timers = #{pool_busy => PoolBusy}},
    ?assertEqual({noreply, State}, handle_info({retry_requests, fault, make_ref()}, State)),
    ?assert(is_map_key(pool_busy, State#state.retry_timers)).

%% Checking a connection out of a saturated pool costs a 100ms timeout, so once
%% one request in a batch has come back saturated the rest must be reported to
%% the core without being attempted. Otherwise a reader pipelining N
%% requests blocks for N x 100ms with its caller's read deadline burning.
pool_busy_short_circuits_the_rest_of_a_batch_test() ->
    StreamId = <<"pool-busy-test">>,
    FragRef = #fragment_ref{offset = 0, uid = 1, size = 100_000},
    Manifest = #manifest{
        first_offset = 0,
        next_offset = 1,
        entries = rabbitmq_stream_s3_manifest:entries([
            #entry{offset = 0, first_timestamp = 0, last_timestamp = 0, size = 100_000, uid = 1}
        ])
    },
    Iterator = rabbitmq_stream_s3_fragment_iterator:init(
        Manifest, 0, fun(_) -> {error, not_found} end
    ),
    %% A fixed concurrency, because the subject is a batch of re-issued
    %% requests and the search would spend several samples ramping up to one.
    {Core0, _} = rabbitmq_stream_s3_remote_reader_core:init(
        StreamId, FragRef, ?SEGMENT_HEADER_B, Iterator, #{
            request_size => 1000,
            max_depth => 4,
            auto_tune => false,
            inflight_initial => 4
        }
    ),
    %% Reads that cannot be served fill the reader to its pinned concurrency;
    %% failing every range then leaves a batch for the retry to re-issue, which
    %% is when a saturated pool costs the most.
    Core1 = lists:foldl(
        fun(_, Acc) ->
            {Acc1, _} = rabbitmq_stream_s3_remote_reader_core:step(
                Acc, {read, ?SEGMENT_HEADER_B, 50_000, chunk_boundary}
            ),
            Acc1
        end,
        Core0,
        lists:seq(1, 3)
    ),
    Core2 = lists:foldl(
        fun({Fragment, Start, _End}, Acc) ->
            {ok, Id} = rabbitmq_stream_s3_remote_reader_core:request_id(Acc, Fragment, Start),
            {Acc1, _} = rabbitmq_stream_s3_remote_reader_core:step(
                Acc, {request_error, Id, Fragment, slow_down}
            ),
            Acc1
        end,
        Core1,
        rabbitmq_stream_s3_remote_reader_core:outstanding_ranges(Core1)
    ),
    {Core, Effects} = rabbitmq_stream_s3_remote_reader_core:step(Core2, {retry, fault}),
    Starts = [E || {start_request, _, _, _, _} = E <- Effects],
    ?assert(length(Starts) > 1),
    State = #state{stream = StreamId, cfg = build_cfg(#{}), core = Core},
    %% Enter the batch as if a checkout had already timed out.
    {State1, pool_busy} = execute_effects(Starts, pool_busy, State),
    %% No request was issued, and the core has every range queued for retry.
    ?assertEqual(#{}, State1#state.requests),
    ?assertEqual(
        [{0, Start, End} || {start_request, _, _, {Start, End}, 0} <- Starts],
        rabbitmq_stream_s3_remote_reader_core:outstanding_ranges(State1#state.core)
    ),
    %% The kind survives the short-circuit. The two differ in what the core
    %% makes of them, so reporting the rest of an exhausted batch as merely busy
    %% would lose the contention signal for every range behind the first.
    {State2, pool_exhausted} = execute_effects(Starts, pool_exhausted, State),
    ?assertEqual(#{}, State2#state.requests).

%% A read cannot complete faster than the tier can deliver what it asked for, so
%% a fixed deadline caps the chunk size the remote tier can serve: past the cap
%% every attempt expires, and the log reader's retries do not rescue it - the
%% bytes a retry waits for are by definition the ones that did not arrive in
%% time, so each attempt meets the same wall.
read_deadline_scales_with_the_bytes_asked_for_test() ->
    Base = ?PENDING_READ_DEADLINE_MS,
    %% A chunk-header over-read is answered on the base budget.
    ?assertEqual(Base, read_deadline_ms(?SEGMENT_HEADER_B, 0, Base)),
    ?assert(read_deadline_ms(?SEGMENT_HEADER_B, 303, Base) < Base + 1_000),
    %% A 512 MiB chunk gets a budget it can actually be delivered in. At the
    %% pessimistic 10 MB/s floor that is ~51s of transfer on top of the base.
    Big = read_deadline_ms(?SEGMENT_HEADER_B, 512 * 1024 * 1024, Base),
    ?assert(Big > Base + 50_000),
    %% The offset counts too, as an upper bound on what the read needs fetched
    %% rather than a tight one: a consumer that attaches mid-fragment starts with
    %% nothing buffered, and an over-estimate costs headroom and nothing else.
    ?assert(
        read_deadline_ms(?SEGMENT_HEADER_B + 100_000_000, 1_000, Base) >
            read_deadline_ms(?SEGMENT_HEADER_B, 1_000, Base)
    ),
    %% Monotonic, so a larger read never gets a smaller budget.
    ?assert(read_deadline_ms(?SEGMENT_HEADER_B, 4_000_000, Base) >= Base).

%% The caller's call timeout must stay above the internal deadline at every read
%% size, or the caller times out first and leaves `from` set for an overlapping
%% read - which needs a buffer reset that is not safe to do underneath one.
call_timeout_exceeds_the_deadline_at_every_size_test() ->
    Base = ?PENDING_READ_DEADLINE_MS,
    lists:foreach(
        fun({Offset, Bytes}) ->
            Deadline = read_deadline_ms(Offset, Bytes, Base),
            CallTimeout = Deadline + ?READ_TIMEOUT_MARGIN_MS,
            ?assert(CallTimeout > Deadline)
        end,
        [
            {?SEGMENT_HEADER_B, 1},
            {?SEGMENT_HEADER_B, 303},
            {?SEGMENT_HEADER_B, 4 * 1024 * 1024},
            {?SEGMENT_HEADER_B, 512 * 1024 * 1024},
            {?SEGMENT_HEADER_B + 64 * 1024 * 1024, 512 * 1024 * 1024},
            {0, 0}
        ]
    ).

%% A truncation on a fragment boundary dropped fragment H at 100 and the leader
%% then uploaded G at the same offset. A reader whose prefetch of H 404'd must
%% land on G, not skip it (issue #397). A 404'd fragment that the manifest still
%% lists is reported missing rather than skipped.
refresh_reads_a_new_fragment_at_the_404_offset_test() ->
    Entry = fun(Offset, Uid) ->
        #entry{offset = Offset, first_timestamp = 0, last_timestamp = 0, size = 100, uid = Uid}
    end,
    Manifest = #manifest{
        first_offset = 0,
        next_offset = 300,
        entries = rabbitmq_stream_s3_manifest:entries([Entry(0, 1), Entry(100, 3), Entry(200, 4)])
    },
    First = fun(NotFound) ->
        {ok, #fragment_ref{offset = O, uid = U}, _} =
            rabbitmq_stream_s3_fragment_iterator:next(
                refresh_iterator1(<<"s">>, NotFound, Manifest)
            ),
        {O, U}
    end,
    %% H is gone: G, at its offset with another UID, is read.
    ?assertEqual({100, 3}, First(#fragment_ref{offset = 100, uid = 2, size = 100})),
    %% The 404'd fragment is still listed: it is missing, and is not skipped.
    ?assertMatch(
        {missing, #fragment_ref{offset = 100, uid = 3}, _, _},
        refresh_iterator1(<<"s">>, #fragment_ref{offset = 100, uid = 3, size = 100}, Manifest)
    ),
    %% Given only an offset, the fragment at it is skipped, as before.
    ?assertEqual({200, 4}, First(100)).

-endif.
