%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(remote_reader_core_SUITE).
-moduledoc """
Tests for the read path functional core.

These tests exercise the pure decision logic in rabbitmq_stream_s3_remote_reader_core
without any S3 interaction, timers, or processes.
""".

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("rabbitmq_stream_s3/include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3, [fragment_ref, group_ref]).
-import_record(rabbitmq_stream_s3_manifest, [entry, manifest]).

-compile([export_all, nowarn_export_all]).

all() ->
    [
        init_requests_data,
        read_served_from_buffer,
        read_awaits_when_buffer_empty,
        retry_after_transient_error,
        two_timeouts_then_retry_succeeds,
        fragment_transition_with_prefetch,
        become_local_at_end_of_manifest,
        not_found_triggers_refresh_iterator,
        %% New tests
        tuner_ramps_while_throughput_answers,
        tuner_starts_at_one_request,
        tuner_ignores_samples_that_delivered_nothing,
        tuner_stops_ramping_when_doubling_stops_paying,
        tuner_reverses_when_the_rate_falls_away,
        tuner_keeps_probing_across_a_plateau,
        tuner_turns_around_when_the_rate_slips,
        tuner_returns_to_the_best_target_it_found,
        tuner_backs_off_on_contention,
        tuner_stays_within_its_bounds,
        tuner_stops_where_the_budget_stops,
        exhausted_pool_is_contention_but_a_growing_one_is_not,
        tuner_off_pins_the_target_where_it_started,
        tuner_moves_the_target_from_what_the_tick_measured,
        fetch_rate_is_measured_over_the_sample_the_shell_stamps,
        sample_survives_an_iterator_refresh,
        tick_with_no_elapsed_time_keeps_the_sample_open,
        served_read_frees_its_bytes_from_the_budget,
        pipeline_fills_to_window_and_depth,
        out_of_order_arrival_is_reassembled,
        mid_pipeline_error_reissues_only_that_range,
        failing_batch_arms_one_timer,
        fully_delivered_range_failing_before_fin_is_dropped,
        open_range_keeps_flushing_its_successors,
        open_range_does_not_pull_the_frontier_back,
        short_completion_refetches_the_gap,
        short_completion_at_the_frontier_refetches_the_gap,
        empty_completion_backs_off,
        over_delivery_is_clipped,
        stale_data_for_dropped_range_is_ignored,
        spill_reaches_past_one_fragment,
        spill_stops_at_the_lookahead_cap,
        placement_pass_does_not_look_ahead,
        window_ceiling_below_the_request_size_is_clamped,
        become_local_answers_the_pending_read,
        become_local_does_not_advance_the_iterator,
        next_fragment_404_refresh_reuses_the_peek,
        next_fragment_flushes_while_current_range_streams,
        exponential_backoff_caps_at_max,
        fatal_error_emits_stop,
        fatal_error_reports_reason_before_stop,
        multi_chunk_data_accumulation,
        prefetch_next_fragment_triggered,
        fragment_transition_without_prefetch_awaits,
        read_at_exact_fragment_boundary,
        mid_fragment_init_position,
        fragment_404_advances_to_next_fragment,
        retry_resets_delay_on_success,
        read_larger_than_buffer_awaits,
        header_overread_capped_at_index_boundary,
        tail_header_overread_below_guard_serves_remaining,
        next_fragment_404_triggers_refresh_iterator,
        stale_404_for_a_left_behind_fragment_keeps_the_prefetch,
        not_found_beyond_the_nearest_prefetch_truncates_there,
        prefetch_404_full_recovery,
        deadline_expired_replies_error_timeout,
        deadline_expired_keeps_the_buffer_for_the_retry,
        deadline_expired_at_a_fragment_boundary_refetches_nothing,
        deadline_expired_disowns_the_retry_timer,
        deadline_expired_clears_a_failed_look_ahead,
        deadline_expired_keeps_an_answered_look_ahead,
        deadline_expired_cancels_the_retry_timers,
        deadline_expired_drops_the_prefetched_next_fragment,
        deadline_expired_keeps_a_404_next_fragment,
        iterator_refresh_cancels_the_retry_timers,
        fragment_404_emits_refresh_iterator,
        known_404_fragment_is_not_refetched,
        last_fragment_404_no_pending_read_refreshes_past_current,
        current_fragment_404_no_pending_read_keeps_next_live_fragment,
        current_and_next_404_read_past_current_keeps_surviving_fragment,
        observe_effects_emitted_for_hit_miss_and_transition,
        %% Every placement pass names the bound that stopped it, which is what
        %% makes "why is this reader not fetching harder?" answerable from
        %% outside the process
        every_placement_pass_reports_exactly_one_stall,
        serve_rate_measures_what_the_consumer_took,
        the_buffer_cannot_lock_fetching_out,
        the_fetch_ceiling_is_the_target_until_the_budget_is_smaller,
        stall_target_reported_when_the_concurrency_target_binds,
        stall_depth_reported_when_the_depth_cap_binds,
        stall_buffer_reported_when_the_consumer_is_behind,
        stall_reach_reported_at_the_end_of_the_manifest,
        stall_peek_failed_reported_when_the_group_fetch_fails,
        %% A retryable error drops only the failed fragment, not all in-flight
        retryable_error_preserves_co_pending_request,
        %% pool_busy backoff (separate from the network-error backoff)
        pool_busy_backoff_capped_at_500,
        pool_busy_delay_resets_on_data,
        pool_busy_backoff_independent_of_network_errors,
        pool_busy_retry_does_not_release_a_throttled_range,
        pool_busy_delay_resets_once_its_range_waits_on_the_other_clock,
        pool_busy_delay_resets_once_its_range_completes_empty,
        become_local_cancels_the_retry_timers,
        partial_throttling_does_not_reset_the_backoff,
        retry_round_in_flight_does_not_reset_the_backoff,
        contention_backoff_is_not_undone_by_its_own_retry,
        backoff_resets_once_the_retried_range_delivers,
        backoff_resets_when_the_retried_range_delivers_but_stays_queued,
        degenerate_prefetch_settings_are_clamped,
        %% Looking one fragment ahead can cost an S3 GET, so it is memoised
        next_fragment_peek_is_fetched_once,
        failed_group_peek_is_retried_on_the_backoff,
        failed_group_peek_is_not_retried_on_the_pool_clock,
        pool_failed_group_peek_is_retried_on_the_pool_clock,
        pool_exhausted_group_peek_is_retried_on_the_pool_clock,
        failed_group_peek_arms_its_own_retry,
        group_fetch_failure_keeps_the_ranges_in_flight,
        read_larger_than_the_window_is_still_served,
        end_of_manifest_transition_drops_outstanding_requests,
        %% Transient group fetch errors must retry, not become local (F3)
        group_fetch_failure_retries_not_become_local,
        group_fetch_failure_on_refreshed_iterator_retries,
        group_fetch_failure_on_refreshed_iterator_drops_cancelled_requests,
        group_fetch_failure_backs_off_and_retries
    ].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

%% ------------------------------------------------------------------
%% Helpers
%% ------------------------------------------------------------------

stream_id() -> <<"test-stream">>.

%% Build a minimal fragment iterator with one or two entries.
%% Returns the iterator already advanced past the first entry (matching
%% the real behavior of find_position in the log reader).
mock_iterator(Entries) ->
    Manifest = build_manifest(Entries),
    GetGroupFun = fun(_) -> {error, not_found} end,
    FirstOffset =
        case Entries of
            [{Off, _, _} | _] -> Off;
            _ -> 0
        end,
    Iterator0 = rabbitmq_stream_s3_fragment_iterator:init(Manifest, FirstOffset, GetGroupFun),
    %% Advance past the current entry (same as advance_past_current in log_reader).
    case rabbitmq_stream_s3_fragment_iterator:next(Iterator0) of
        {ok, _, It} -> It;
        _ -> Iterator0
    end.

build_manifest([]) ->
    #manifest{};
build_manifest(Entries) ->
    #manifest{
        first_offset = element(1, hd(Entries)),
        next_offset = element(1, lists:last(Entries)) + 100,
        entries = entries_bin(Entries)
    }.

entries_bin(Entries) ->
    rabbitmq_stream_s3_manifest:entries(fragment_entries(Entries)).

fragment_entries(Entries) ->
    [
        #entry{offset = Offset, first_timestamp = 0, last_timestamp = 0, size = Size, uid = Uid}
     || {Offset, Size, Uid} <- Entries
    ].

group_entries(Groups) ->
    [
        #entry{offset = Offset, first_timestamp = 0, last_timestamp = 0, kind = group, uid = Uid}
     || {Offset, _, Uid} <- Groups
    ].

%% Build an iterator whose manifest is the given fragment entries followed by a
%% group entry, and whose group fetch fails transiently. After init advances
%% past the first fragment the iterator points at the group, so the next call to
%% `next/1` descends into it and returns `{error, {group_fetch_failed, _}}`.
mock_iterator_failing_group(FragEntries, {GroupOffset, _, GroupUid}) ->
    FirstOffset = element(1, hd(FragEntries)),
    Manifest = #manifest{
        first_offset = FirstOffset,
        next_offset = GroupOffset + 100,
        entries = rabbitmq_stream_s3_manifest:entries(
            fragment_entries(FragEntries) ++ group_entries([{GroupOffset, 0, GroupUid}])
        )
    },
    %% A transient S3 error (not `not_found`, which would mean the group was
    %% deleted by retention and is skipped).
    GetGroupFun = fun(_) -> {error, slow_down} end,
    Iterator0 = rabbitmq_stream_s3_fragment_iterator:init(Manifest, FirstOffset, GetGroupFun),
    case rabbitmq_stream_s3_fragment_iterator:next(Iterator0) of
        {ok, _, It} -> It;
        _ -> Iterator0
    end.

%% As `mock_iterator_failing_group/2`, but counting the attempts.
mock_iterator_counting_failing_group(FragEntries, GroupRef, Counter) ->
    mock_iterator_counting_failing_group(FragEntries, GroupRef, Counter, slow_down).

%% `Reason` is what the group fetch fails with, which is what decides the clock
%% the core retries it on.
mock_iterator_counting_failing_group(FragEntries, {GroupOffset, _, GroupUid}, Counter, Reason) ->
    FirstOffset = element(1, hd(FragEntries)),
    Manifest = #manifest{
        first_offset = FirstOffset,
        next_offset = GroupOffset + 100,
        entries = rabbitmq_stream_s3_manifest:entries(
            fragment_entries(FragEntries) ++ group_entries([{GroupOffset, 0, GroupUid}])
        )
    },
    GetGroupFun = fun(_) ->
        counters:add(Counter, 1, 1),
        {error, Reason}
    end,
    Iterator0 = rabbitmq_stream_s3_fragment_iterator:init(Manifest, FirstOffset, GetGroupFun),
    case rabbitmq_stream_s3_fragment_iterator:next(Iterator0) of
        {ok, _, It} -> It;
        _ -> Iterator0
    end.

%% Build an iterator whose manifest is the given fragment entries followed by
%% one group node per `Children` entry, each holding that one fragment. Every
%% descent into a group counts against `Counter`, which is what makes the cost
%% of looking one fragment ahead - a synchronous S3 GET in production - visible
%% to a test.
mock_iterator_counting_groups(FragEntries, Children, Counter) ->
    FirstOffset = element(1, hd(FragEntries)),
    Manifest = #manifest{
        first_offset = FirstOffset,
        next_offset = element(1, lists:last(Children)) + 100,
        entries = rabbitmq_stream_s3_manifest:entries(
            fragment_entries(FragEntries) ++ group_entries(Children)
        )
    },
    GetGroupFun = fun(#group_ref{offset = Offset}) ->
        counters:add(Counter, 1, 1),
        [Child] = [C || {O, _, _} = C <- Children, O =:= Offset],
        {ok, entries_bin([Child])}
    end,
    Iterator0 = rabbitmq_stream_s3_fragment_iterator:init(Manifest, FirstOffset, GetGroupFun),
    case rabbitmq_stream_s3_fragment_iterator:next(Iterator0) of
        {ok, _, It} -> It;
        _ -> Iterator0
    end.

frag_ref(Offset, Size, Uid) ->
    rabbitmq_stream_s3_test_helpers:frag_ref(Offset, Size, Uid).

init(StreamId, FragRef, Position, Iterator) ->
    init(StreamId, FragRef, Position, Iterator, #{}).

%% The search is off unless a case asks for it. It starts at one request and
%% ramps into its operating point over several samples, so with it on every case
%% that observes what a reader issues would be observing where the ramp had got
%% to. The cases whose subject is the search turn it back on and drive the
%% samples themselves.
init(StreamId, FragRef, Position, Iterator, Opts) ->
    rabbitmq_stream_s3_remote_reader_core:init(
        StreamId, FragRef, Position, Iterator, Opts#{
            auto_tune => maps:get(auto_tune, Opts, false)
        }
    ).

%% The core addresses a request by the id the pipeline minted for it, which is
%% not something a test should have to track: what a test knows is which byte
%% range S3 is answering. These resolve one to the other, so a case still reads
%% as "the response to the range starting here". `deliver/4` and `fail/3` take
%% the fragment's oldest outstanding range; tests that pipeline several ranges
%% of one fragment name the range explicitly with `deliver/5` and `fail/4`.
deliver(State, Fragment, Data, DoneOrContinue) ->
    deliver(State, Fragment, range_start(State, Fragment), Data, DoneOrContinue).

deliver(State, Fragment, RangeStart, Data, DoneOrContinue) ->
    rabbitmq_stream_s3_remote_reader_core:step(
        State, {data, request_id(State, Fragment, RangeStart), Data, DoneOrContinue}
    ).

fail(State, Fragment, Reason) ->
    fail(State, Fragment, range_start(State, Fragment), Reason).

fail(State, Fragment, RangeStart, Reason) ->
    rabbitmq_stream_s3_remote_reader_core:step(
        State, {request_error, request_id(State, Fragment, RangeStart), Fragment, Reason}
    ).

%% A range no longer in the queue has no id; the core drops such an event as
%% stale, so any id it cannot match will do. Zero is never minted.
request_id(State, Fragment, RangeStart) ->
    case rabbitmq_stream_s3_remote_reader_core:request_id(State, Fragment, RangeStart) of
        {ok, Id} -> Id;
        error -> 0
    end.

%% Fail a range and let its retry timer fire, which is the only thing that puts
%% the range back in flight. Tests that escalate a backoff must go through this:
%% a second error for a range already queued for retry is a stale duplicate and
%% is ignored, so back-to-back `fail/3` calls would not advance the delay.
%% Returns the failure's effects, not the retry's.
fail_then_retry(State0, Fragment, Reason) ->
    {State1, Effects} = fail(State0, Fragment, Reason),
    {State, _} = retry(State1, backoff_kind(Reason)),
    {State, Effects}.

%% Each backoff kind has its own timer, so a range waits on the one its failure
%% armed: releasing it means firing that kind's timer, not the other's.
backoff_kind(pool_busy) -> pool_busy;
backoff_kind(_Reason) -> fault.

retry(State, Kind) ->
    rabbitmq_stream_s3_remote_reader_core:step(State, {retry, Kind}).

range_start(State, Fragment) ->
    Ranges = rabbitmq_stream_s3_remote_reader_core:outstanding_ranges(State),
    case [Start || {F, Start, _} <- Ranges, F =:= Fragment] of
        [Start | _] -> Start;
        [] -> error({no_outstanding_range, Fragment, Ranges})
    end.

read(State, Offset, Bytes) ->
    rabbitmq_stream_s3_remote_reader_core:step(State, {read, Offset, Bytes, chunk_boundary}).

%% The `start_request` effects, without the id the core minted for each: what a
%% case is checking is which range of which fragment was asked for.
starts(Effects) ->
    [{Key, Range, Fragment} || {start_request, _Id, Key, Range, Fragment} <- Effects].

%% The reply effects, with their payloads flattened. A read is answered with
%% iodata - the blocks the buffer holds, unflattened, so the send path can put
%% them straight on the socket - and what a test is checking is the bytes.
replies(Effects) ->
    [flatten_reply(E) || {reply, _} = E <- Effects].

flatten_reply({reply, {ok, Data}}) -> {reply, {ok, iolist_to_binary(Data)}};
flatten_reply(Effect) -> Effect.

%% The ranges the core has asked for and not yet been answered.
outstanding_ranges(State) ->
    rabbitmq_stream_s3_remote_reader_core:outstanding_ranges(State).

fragment_ranges(State, Fragment) ->
    [{Start, End} || {F, Start, End} <- outstanding_ranges(State), F =:= Fragment].

%% What the window and the depth cap are bounding: `{Outstanding, InFlight}`.
load(State) ->
    rabbitmq_stream_s3_remote_reader_core:load(State).

fetch_rate(State) ->
    rabbitmq_stream_s3_remote_reader_core:fetch_rate(State).

%% Close a measurement sample of `ElapsedUs`, which the shell would have measured
%% off a real clock and this drives directly.
tick(State, ElapsedUs) ->
    rabbitmq_stream_s3_remote_reader_core:step(State, {tune_tick, ElapsedUs}).

inflight_target(State) ->
    rabbitmq_stream_s3_remote_reader_core:inflight_target(State).

%% A reader whose fragment is far larger than anything these will fetch, so
%% nothing but the search decides the target.
tuner_state(Opts) ->
    FragRef = frag_ref(0, 100_000_000, 42),
    Iterator = mock_iterator([{0, 100_000_000, 42}]),
    {S, _} = init(
        stream_id(),
        FragRef,
        ?SEGMENT_HEADER_B,
        Iterator,
        maps:merge(
            #{
                request_size => 1000,
                max_memory => 200_000_000,
                auto_tune => true
            },
            Opts
        )
    ),
    S.

%% Past the ramp and into the one-step-at-a-time search, which is where a reader
%% spends its time. Reached the way a reader reaches it - the search starts at
%% one request, doubles while the rate answers, and halves once it stops - so
%% the target these start from is what that leaves behind (8) rather than
%% something a case picks.
climbing(State) ->
    lists:foldl(
        fun(Rate, Acc) -> tune(Rate, Acc) end,
        State,
        [1000, 2000, 4000, 8000, 16_000, 16_000]
    ).

%% Feed the search a run of sample rates, and return the target it held after
%% each. The first rate only establishes a baseline, so it yields no target.
rates(State, Rates) ->
    {_, Targets} = lists:foldl(
        fun(Rate, {Acc, Seen}) ->
            Acc1 = tune(Rate, Acc),
            {Acc1, [inflight_target(Acc1) | Seen]}
        end,
        {State, []},
        Rates
    ),
    tl(lists:reverse(Targets)).

tune(Rate, State) ->
    rabbitmq_stream_s3_remote_reader_core:tune(Rate, State).

%% Answer every outstanding range of a fragment, in queue order, with the
%% fragment's byte pattern.
serve_all(State0, Fragment) ->
    lists:foldl(
        fun({Start, End}, Acc) ->
            {Acc1, _} = deliver(Acc, Fragment, Start, pattern(Start, End - Start + 1), done),
            Acc1
        end,
        State0,
        fragment_ranges(State0, Fragment)
    ).

%% A fragment's bytes: each byte is its own offset modulo 251, so any read can
%% be checked against the position it claims to come from.
pattern(Pos, Len) ->
    <<<<(P rem 251)>> || P <- lists:seq(Pos, Pos + Len - 1)>>.

%% ------------------------------------------------------------------
%% Tests
%% ------------------------------------------------------------------

init_requests_data(_Config) ->
    %% On init, the core should emit a start_request effect for the current fragment.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {_State, Effects} = init(stream_id(), FragRef, 64, Iterator),
    ?assertMatch([{start_request, _, _, _, 0}], Effects).

read_served_from_buffer(_Config) ->
    %% After data arrives, a read at that position is served immediately.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, [{start_request, _Id, _Key, _Range, 0}]} =
        init(stream_id(), FragRef, 64, Iterator),

    %% Simulate data arriving (1024 bytes starting at position 64).
    Data = binary:copy(<<0>>, 1024),
    {S1, _} = deliver(S0, 0, Data, done),

    %% Now request a read at position 64, 100 bytes.
    {_S2, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {read, 64, 100, chunk_boundary}
    ),
    ?assertMatch([{reply, {ok, _}} | _], Effects),
    [{reply, {ok, ResultData}} | _] = replies(Effects),
    ?assertEqual(100, byte_size(ResultData)).

read_awaits_when_buffer_empty(_Config) ->
    %% A read when no data is buffered produces no reply (awaiting data).
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),

    {_S1, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S0, {read, 64, 100, chunk_boundary}
    ),
    %% No reply effect — the read is pending.
    Replies = replies(Effects),
    ?assertEqual([], Replies).

retry_after_transient_error(_Config) ->
    %% A transient error (slow_down) produces a set_timer effect.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),

    {_S1, Effects} = fail(S0, 0, slow_down),
    ?assertMatch([{set_timer, _, _}], Effects).

two_timeouts_then_retry_succeeds(_Config) ->
    %% Two timeouts increase retry delay. Then retry + data arrival serves the read.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),

    %% Issue a read.
    {S1, _} = rabbitmq_stream_s3_remote_reader_core:step(S0, {read, 64, 100, chunk_boundary}),

    %% First timeout.
    {S2, E1} = fail_then_retry(S1, 0, timeout),
    ?assertMatch([{set_timer, fault, 1000}], E1),

    %% Second timeout — delay doubles.
    {S3, E2} = fail(S2, 0, timeout),
    ?assertMatch([{set_timer, fault, 2000}], E2),

    %% Retry fires, new request starts.
    {S4, E3} = retry(S3, fault),
    ?assertMatch([{start_request, _, _, _, 0} | _], E3),

    %% Data arrives, read is served.
    Data = binary:copy(<<0>>, 1024),
    {_S5, E4} = deliver(S4, 0, Data, done),
    Replies4 = replies(E4),
    ?assertMatch([{reply, {ok, _}}], Replies4).

fragment_transition_with_prefetch(_Config) ->
    %% When read position exceeds current fragment and next is pre-fetched,
    %% transition happens immediately.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 300, 43}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),

    %% Fill current fragment buffer completely.
    Data = binary:copy(<<0>>, 200),
    {S1, _} = deliver(S0, 0, Data, done),

    %% Pre-fetch next fragment data.
    NextData = binary:copy(<<1>>, 300),
    {S2, _} = deliver(S1, 100, NextData, done),

    %% Read past end of current fragment (position 64 + 200 = 264 > 64 + 200).
    {_S3, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S2, {read, 264, 50, chunk_boundary}
    ),
    ?assertMatch([{reply, {next_fragment, 100}} | _], Effects).

become_local_at_end_of_manifest(_Config) ->
    %% When iterator is exhausted and refresh returns end_of_manifest,
    %% the core signals become_local.
    FragRef = frag_ref(0, 100, 42),
    %% Single-entry manifest — iterator will be exhausted after init advances past it.
    Iterator = mock_iterator([{0, 100, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),

    %% Fill buffer to end of fragment.
    Data = binary:copy(<<0>>, 100),
    {S1, _} = deliver(S0, 0, Data, done),

    %% Read past end triggers refresh_iterator effect.
    {S2, E1} = rabbitmq_stream_s3_remote_reader_core:step(S1, {read, 164, 50, chunk_boundary}),
    ?assertMatch([{refresh_iterator, 0}], E1),

    %% Shell reports end_of_manifest.
    {_S3, E2} = rabbitmq_stream_s3_remote_reader_core:step(
        S2, {iterator_refreshed, end_of_manifest}
    ),
    ?assertMatch([{cancel_timers, all}, {reply, {become_local, 0}}], E2).

not_found_triggers_refresh_iterator(_Config) ->
    %% A 404 on the current fragment triggers a refresh_iterator effect.
    %% If the refreshed iterator is exhausted, become_local.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),

    %% Issue a read.
    {S1, _} = rabbitmq_stream_s3_remote_reader_core:step(S0, {read, 64, 100, chunk_boundary}),

    %% Request returns 404.
    {S2, E1} = fail(S1, 0, not_found),
    ?assertMatch([{cancel_requests, all}, {refresh_iterator, #fragment_ref{offset = 0}}], E1),

    %% Shell reports no more fragments → become_local.
    {_S3, E2} = rabbitmq_stream_s3_remote_reader_core:step(
        S2, {iterator_refreshed, end_of_manifest}
    ),
    ?assertMatch([{cancel_timers, all}, {reply, {become_local, 0}}], E2).

%% Regression for #173. When the CURRENT fragment 404s while no read is pending
%% and the manifest has further live fragments, the refresh must advance past
%% the current (404'd) fragment's own offset, not the next fragment's offset.
%% The iterator is positioned past the current entry at init, so refreshing past
%% the next entry's offset would silently skip a live fragment.
current_fragment_404_no_pending_read_keeps_next_live_fragment(_Config) ->
    %% Three live fragments. The reader is on the first (offset 0); the iterator
    %% is positioned at the second (offset 100) after init advances past 0.
    Entries = [{0, 1_000_000, 1}, {100, 1_000_000, 2}, {200, 1_000_000, 3}],
    FragRef = frag_ref(0, 1_000_000, 1),
    Iterator = mock_iterator(Entries),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),

    %% The current fragment 404s before any read is pending: no effect yet, the
    %% reader just records current_not_found.
    {S1, E0} = fail(S0, 0, not_found),
    ?assertMatch([{cancel_requests, all}], E0),

    %% A later read wants bytes past the (empty) buffer, taking the
    %% current_not_found path. The refresh must target the current 404'd fragment
    %% (0), NOT the next live fragment's offset (100). Before the fix this was
    %% {refresh_iterator, 100}, which made the shell skip fragment 100.
    {S2, E1} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {read, 64, 100, chunk_boundary}
    ),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 0}}], E1),

    %% The shell refreshes past offset 0, leaving the iterator at the live
    %% fragment 100. The reader resumes there rather than skipping to 200.
    RefreshedIterator = mock_iterator(Entries),
    {_S3, E2} = rabbitmq_stream_s3_remote_reader_core:step(
        S2, {iterator_refreshed, RefreshedIterator}
    ),
    ?assertMatch(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {next_fragment, 100}} | _], E2
    ).

%% Regression for #173, the subtle interleaving: the current fragment 404s
%% (current_not_found = true) AND its prefetched next fragment also 404s
%% (next = not_found) before any read, then the consumer reads PAST the current
%% fragment. That read takes try_fragment_transition's `next = not_found` clause
%% (the path-1 producer of not_found_check_range), but current_not_found is also
%% set. The refresh must still target the current fragment's offset, not the
%% next's, so a fragment that survived retention after both 404'd offsets is not
%% skipped. Refreshing past the current (smaller) offset is always safe because
%% refresh_iterator re-derives position from the live manifest and lands on the
%% first surviving fragment greater than the target.
current_and_next_404_read_past_current_keeps_surviving_fragment(_Config) ->
    %% Fragments 0, 100, 200 live at init; the reader is on 0, iterator at 100.
    Entries = [{0, 1_000_000, 1}, {100, 1_000_000, 2}, {200, 1_000_000, 3}],
    FragRef = frag_ref(0, 1_000_000, 1),
    Iterator = mock_iterator(Entries),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),

    %% Fill the current fragment's buffer so a read past it transitions rather
    %% than awaiting more data for the current fragment.
    Data = binary:copy(<<0>>, 1_000_000),
    {S1, _} = deliver(S0, 0, Data, done),

    %% Current fragment (0) 404s with no read pending: records current_not_found.
    %% Its range is already complete, so the 404 is addressed explicitly.
    {S2, _} = fail(S1, 0, ?SEGMENT_HEADER_B, not_found),
    %% The prefetched next fragment (100) also 404s: sets next = not_found. Now
    %% both flags are set on the same state. The current fragment's 404 already
    %% dropped every queued range, so this one is addressed explicitly too.
    {S3, _} = fail(S2, 100, ?SEGMENT_HEADER_B, not_found),

    %% Read past the end of the current fragment (>= 64 + 1_000_000). This takes
    %% try_fragment_transition (next = not_found), but current_not_found is also
    %% set, so the refresh must target the current offset (0), not 100.
    {S4, E1} = rabbitmq_stream_s3_remote_reader_core:step(
        S3, {read, 64 + 1_000_000, 100, chunk_boundary}
    ),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 0}}], E1),

    %% With 0 and 100 both gone from the tier, the refresh lands on the surviving
    %% fragment 200 - not skipped, not become_local.
    RefreshedIterator = mock_iterator([{0, 1_000_000, 1}, {200, 1_000_000, 3}]),
    {_S5, E2} = rabbitmq_stream_s3_remote_reader_core:step(
        S4, {iterator_refreshed, RefreshedIterator}
    ),
    ?assertMatch(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {next_fragment, 200}} | _], E2
    ).

%% ------------------------------------------------------------------
%% Prefetch window and retry tests
%% ------------------------------------------------------------------

%% ------------------------------------------------------------------
%% Concurrency search
%%
%% The search is a pure function of the sample's rate and the state, so these
%% feed it rates directly rather than arranging a store that produces them.
%% `rates/2` returns the target after each sample, which is what the search is.
%%
%% Three properties of the curve are what the cases below pin down. Throughput
%% is not monotonic in concurrency, so a search that could only climb would walk
%% past the peak and stay there. A run of readings inside the epsilon is a
%% plateau rather than a peak, so a search that held still on one would never
%% move again. And past the peak the curve is broad and shallow, so a slide
%% shows up as noise at every individual step and has to be caught against the
%% best rate seen rather than against the previous one.
%% ------------------------------------------------------------------

tuner_ramps_while_throughput_answers(_Config) ->
    S = tuner_state(#{max_depth => 128}),
    ?assertEqual(1, inflight_target(S)),
    ?assertEqual([2, 4, 8], rates(S, [1000, 2000, 4000, 8000])).

tuner_starts_at_one_request(_Config) ->
    %% What a reader fetches stays proportional to what its consumer has asked
    %% for. Starting the search at the operating point instead charges the whole
    %% target to `init/1`, which runs before the consumer has read anything: a
    %% client that reads one message would download the target's worth of bytes
    %% and hold the target's share of the general pool to do it.
    S = tuner_state(#{max_depth => 128, inflight_initial => 32}),
    ?assertEqual(1, inflight_target(S)),
    %% And it is the ramp, not the setting, that reaches the operating point -
    %% five samples of a rate that keeps answering, which is a second of reading.
    ?assertEqual([2, 4, 8, 16, 32], rates(S, [1000, 2000, 4000, 8000, 16_000, 32_000])).

tuner_ignores_samples_that_delivered_nothing(_Config) ->
    %% A consumer that pauses, or that has yet to issue its first read, is not
    %% evidence that the target is too high. Judged as a reading it would be:
    %% a zero rate cannot improve on a zero rate, so the ramp would read the
    %% pause as "doubling stopped paying", halve, and leave the climb to walk
    %% back up a step at a time.
    S = climbing(tuner_state(#{max_depth => 128})),
    ?assertEqual(8, inflight_target(S)),
    ?assertEqual([8, 8, 8], rates(S, [0, 0, 0, 0])),
    %% The baseline survives the pause, so the sample that does carry bytes is
    %% judged against the last one that did rather than against the silence.
    ?assertEqual([8, 9], rates(S, [10_000, 0, 12_000])).

tuner_stops_ramping_when_doubling_stops_paying(_Config) ->
    %% The sample that halves also drops its baseline, since the rate it just
    %% measured belongs to a target the reader has left, so the sample after it
    %% re-reads before moving again.
    S = tuner_state(#{max_depth => 128}),
    ?assertEqual([2, 4, 2, 2, 3], rates(S, [1000, 2000, 4000, 4000, 9000, 20_000])).

tuner_reverses_when_the_rate_falls_away(_Config) ->
    S = climbing(tuner_state(#{max_depth => 128})),
    ?assertEqual([9, 10, 9], rates(S, [1000, 2000, 4000, 1000])).

tuner_keeps_probing_across_a_plateau(_Config) ->
    S = climbing(tuner_state(#{max_depth => 128})),
    ?assertEqual([9, 10, 11], rates(S, [10_000, 10_200, 9_900, 10_100])).

tuner_turns_around_when_the_rate_slips(_Config) ->
    S = climbing(tuner_state(#{max_depth => 128})),
    ?assertEqual([9, 10, 9], rates(S, [10_000, 10_200, 10_100, 9_500])).

tuner_returns_to_the_best_target_it_found(_Config) ->
    %% Back to the best in one move, rather than unwinding at the pace it
    %% drifted.
    S = climbing(tuner_state(#{max_depth => 128})),
    ?assertEqual([9, 10, 8, 8], rates(S, [10_000, 10_200, 10_100, 5_000, 4_000])).

tuner_backs_off_on_contention(_Config) ->
    %% S3 asking the reader to slow down reports the far side of the peak
    %% directly rather than leaving it to be inferred from a slower sample, so it
    %% is worth more than the one step a falling rate buys. `pool_busy` is not
    %% this; see `note_contention/2`.
    %% Ramped up first: the backoff gives back a quarter of the target, which is
    %% only observable once the search has one to give back.
    S = climbing(tuner_state(#{max_depth => 128})),
    ?assertEqual(8, inflight_target(S)),
    {S1, _} = fail(S, 0, slow_down),
    {S2, _} = tick(S1, 100_000),
    ?assertEqual(6, inflight_target(S2)),
    %% The sample's count is cleared with it, so one round of failures costs one
    %% backoff rather than one per failed range.
    {S3, _} = tick(S2, 100_000),
    ?assertEqual(6, inflight_target(S3)).

exhausted_pool_is_contention_but_a_growing_one_is_not(_Config) ->
    %% A checkout that finds nothing free means two different things either side
    %% of the pool's ceiling. Below it the pool is opening connections and the
    %% wait is the cost of the growth this reader asked for, so counting it
    %% would make every attempt to grow undo itself. At the ceiling there is
    %% nothing left to open and the wait is other readers, so coming down is the
    %% only move that helps.
    S0 = climbing(tuner_state(#{max_depth => 32})),
    ?assertEqual(8, inflight_target(S0)),
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 100),
    [{0, Start, _} | _] = outstanding_ranges(S1),
    %% Growing: the target is left where it was.
    {S2, _} = fail(S1, 0, Start, pool_busy),
    {S3, _} = tick(S2, 100_000),
    ?assertEqual(8, inflight_target(S3)),
    %% At the ceiling: a quarter given back, the same as a `slow_down`.
    {S4, _} = fail(S3, 0, Start, pool_exhausted),
    {S5, _} = tick(S4, 100_000),
    ?assertEqual(6, inflight_target(S5)).

%% The search must not climb past the concurrency the fetch budget can express.
%% `fetch_ceiling/1` is `min(Target * request_size, max_memory div 2)`, so once
%% the target is worth more than half of `max_memory` the knob is disconnected:
%% raising it changes no budget and gates nothing, every sample up there is flat
%% by construction, and `classify/2` answers a flat sample by stepping further
%% the way it was already going. The target then drifts to `max_depth` through
%% ground it cannot get a reading from, and reports a concurrency the reader
%% never attempts. See amazon-mq/rabbitmq-stream-s3#373.
%%
%% 65_000 of memory at 1000-byte requests gives the fetch half 32_500, which is
%% deliberately not a whole number of requests. `room_for_bytes/1` stalls only
%% once committed has reached the ceiling, so it admits a range while committed
%% is still under 32_500: the budget is worth 33 requests, not 32. A ceiling
%% computed by truncating would clamp to 32 and make the target, rather than the
%% budget, the bound - so the exact-multiple case cannot show that error and this
%% one can. Both are well below the `max_depth` of 64 the ramp would otherwise
%% double into.
tuner_stops_where_the_budget_stops(_Config) ->
    S = tuner_state(#{request_size => 1000, max_memory => 65_000, max_depth => 64}),
    ?assertEqual(1, inflight_target(S)),
    %% The list runs two samples past the ceiling on purpose. Reaching it is what
    %% the clamp does; staying there is what the ramp's hold arm does, and that
    %% arm has to be guarded on this ceiling rather than on `max_depth`. Guarded
    %% on `max_depth` the first seven targets are identical and the eighth halves
    %% to 16, so a shorter list cannot tell the two apart.
    Rates = [1000, 2000, 4000, 8000, 16_000, 32_000, 64_000, 128_000, 128_000, 128_000],
    ?assertEqual([2, 4, 8, 16, 32, 33, 33, 33, 33], rates(S, Rates)),
    %% An exact multiple clamps to exactly that many requests, with no rounding
    %% to hide a truncation either way.
    Exact = tuner_state(#{request_size => 1000, max_memory => 64_000, max_depth => 64}),
    ?assertEqual([2, 4, 8, 16, 32, 32, 32, 32, 32], rates(Exact, Rates)).

tuner_stays_within_its_bounds(_Config) ->
    %% `max_depth` is the ceiling the search may not cross, and one request is
    %% the floor: at zero `room/1` refuses however far behind the consumer
    %% falls, so nothing would ever be requested again.
    Up = rates(tuner_state(#{max_depth => 12}), [1000, 2000, 4000, 8000, 16_000]),
    ?assertEqual([2, 4, 8, 12], Up),
    %% Coming back down is asserted as the sequence it walks rather than as a
    %% range. `retarget/2` clamps every write to `[1, min(max_depth,
    %% expressible_target)]` - here the former, since this fixture's budget is far
    %% larger than its depth cap - so a range
    %% check is a test of that clamp and of nothing else: it holds whatever the
    %% steps in between do, including with `step_target/2` inverted or the
    %% return-to-best arm deleted.
    Down = rates(
        climbing(tuner_state(#{max_depth => 12})),
        [1000, 500, 250, 125, 60, 30]
    ),
    ?assertEqual([7, 6, 6, 7, 6], Down),
    %% The floor is the clamp's own case: `step_target/2` subtracts a
    %% proportion, so at a target of one a down step reaches zero, and a target
    %% of zero has `room/1` refuse however far behind the consumer falls -
    %% nothing would ever be requested again.
    AtFloor = climbing(tuner_state(#{max_depth => 1})),
    ?assertEqual(1, inflight_target(AtFloor)),
    ?assertEqual([1, 1, 1], rates(AtFloor, [1000, 500, 250, 125])).

tuner_off_pins_the_target_where_it_started(_Config) ->
    %% The way back, if searching ever proves to be the wrong call: the reader
    %% runs at a fixed concurrency.
    S = tuner_state(#{max_depth => 128, inflight_initial => 16, auto_tune => false}),
    ?assertEqual([16, 16, 16], rates(S, [1000, 2000, 4000, 8000])).

tuner_moves_the_target_from_what_the_tick_measured(_Config) ->
    %% The search is tested directly above; this is the wiring. Bytes delivered
    %% over a sample the shell stamped become a rate, the rate moves the target,
    %% and the raised target issues against itself in the same pass rather than
    %% waiting for a delivery that may be a whole sample away.
    {S0, _} = pipelined_state(#{
        max_memory => 200_000_000, max_depth => 128, auto_tune => true
    }),
    ?assertEqual(1, inflight_target(S0)),
    {S1, _} = deliver(S0, 0, 8, pattern(8, 1000), done),
    {S2, _} = tick(S1, 100_000),
    ?assertEqual(10_000, fetch_rate(S2)),
    %% The first sample with bytes in it is the baseline, so it moves nothing.
    ?assertEqual(1, inflight_target(S2)),
    %% Better than the baseline, so the ramp doubles - and the pass the tick
    %% drives issues into the room that made.
    {S3, _} = deliver(S2, 0, 1008, pattern(1008, 4000), done),
    {S4, Effects} = tick(S3, 100_000),
    ?assertEqual(2, inflight_target(S4)),
    ?assertMatch([_ | _], [E || {start_request, _, _, _, _} = E <- Effects]).

sample_survives_an_iterator_refresh(_Config) ->
    %% The refresh rebuilds the state part-way through a measurement sample, but
    %% the sample's other term is the shell's: `sample_at` moves on the tick and
    %% nothing here can move it. Dropping the bytes while the elapsed time stays
    %% whole would report a reader that had just delivered a megabyte as one
    %% that had delivered a fraction of it, and the search would act on the
    %% difference.
    Entries = [{0, 500, 42}, {100, 500, 43}],
    {S0, _} = init(
        stream_id(),
        frag_ref(0, 500, 42),
        ?SEGMENT_HEADER_B,
        mock_iterator(Entries),
        #{request_size => 1000, max_memory => 200_000, max_depth => 8, auto_tune => true}
    ),
    {S1, _} = deliver(S0, 0, ?SEGMENT_HEADER_B, pattern(?SEGMENT_HEADER_B, 500), done),
    {S2, _} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {iterator_refreshed, mock_iterator(Entries)}
    ),
    %% A tenth of a second for 500 bytes is 5 kB/s, whatever happened to the
    %% state in between.
    {S3, _} = tick(S2, 100_000),
    ?assertEqual(5000, fetch_rate(S3)).

fetch_rate_is_measured_over_the_sample_the_shell_stamps(_Config) ->
    %% The core has no clock: elapsed time arrives as an input on the tick, so a
    %% rate can be measured without `step/2` ever depending on when it was
    %% called - and a test can drive a sample of any length in no time at all.
    {S0, _} = pipelined_state(#{max_memory => 200_000, max_depth => 32}),
    ?assertEqual(undefined, fetch_rate(S0)),
    %% 2000 bytes delivered over a tenth of a second is 20 kB/s.
    {S1, _} = deliver(S0, 0, 8, pattern(8, 1000), done),
    {S2, _} = deliver(S1, 0, 1008, pattern(1008, 1000), done),
    {S3, _} = tick(S2, 100_000),
    ?assertEqual(20_000, fetch_rate(S3)),
    %% The sample closes with it: the next one counts only what arrives after,
    %% so a burst is not credited to every sample that follows it.
    {S4, _} = tick(S3, 100_000),
    ?assertEqual(0, fetch_rate(S4)),
    %% Same bytes, ten times the sample, a tenth of the rate. Nothing here reads
    %% a clock, so the two differ only by what the shell stamped.
    {S5, _} = deliver(S4, 0, 2008, pattern(2008, 1000), done),
    {S6, _} = tick(S5, 1_000_000),
    ?assertEqual(1000, fetch_rate(S6)).

tick_with_no_elapsed_time_keeps_the_sample_open(_Config) ->
    %% A tick delivered twice, or early enough that the clock has not moved,
    %% carries no measurement. Dividing by it would fail; crediting the bytes to
    %% a zero-length sample would read as an unbounded rate. They stay in the
    %% sample instead, so the next tick to carry real elapsed time counts them.
    {S0, _} = pipelined_state(#{max_memory => 200_000, max_depth => 32}),
    {S1, _} = deliver(S0, 0, 8, pattern(8, 1000), done),
    {S2, _} = tick(S1, 0),
    ?assertEqual(undefined, fetch_rate(S2)),
    {S3, _} = tick(S2, 100_000),
    ?assertEqual(10_000, fetch_rate(S3)).

pipeline_fills_to_window_and_depth(_Config) ->
    %% The window bounds the bytes outstanding and max_depth bounds the number
    %% of requests; whichever binds first stops the frontier.
    {ByWindow, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    ?assertEqual(
        [{8, 1007}, {1008, 2007}, {2008, 3007}, {3008, 4007}],
        fragment_ranges(ByWindow, 0)
    ),
    {ByDepth, _} = pipelined_state(#{max_memory => 2_000_000, max_depth => 3}),
    ?assertEqual(3, length(fragment_ranges(ByDepth, 0))).

out_of_order_arrival_is_reassembled(_Config) ->
    %% Responses to concurrent range requests interleave, but the read buffer
    %% only takes contiguous appends. Bytes for a range whose predecessors are
    %% unfinished are held back and appended once it reaches the head.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    %% Answer the third and second ranges; nothing can be served yet.
    {S1, _} = deliver(S0, 0, 2008, pattern(2008, 1000), done),
    {S2, E2} = read(S1, 8, 3000),
    ?assertEqual([], replies(E2)),
    {S3, _} = deliver(S2, 0, 1008, pattern(1008, 1000), done),
    {S4, E4} = read(S3, 8, 3000),
    ?assertEqual([], replies(E4)),
    %% The first range closes the gap, and all three flush in order.
    {_S5, E5} = deliver(S4, 0, 8, pattern(8, 1000), done),
    ?assertEqual([{reply, {ok, pattern(8, 3000)}}], replies(E5)).

mid_pipeline_error_reissues_only_that_range(_Config) ->
    %% One range failing must not disturb the others, and the retry must re-issue
    %% exactly the failed range rather than the frontier.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    Before = fragment_ranges(S0, 0),
    {S1, E1} = fail(S0, 0, 1008, slow_down),
    ?assertMatch([{set_timer, fault, 1000}], E1),
    ?assertEqual(Before, fragment_ranges(S1, 0)),
    {_S2, E2} = retry(S1, fault),
    ?assertEqual(
        [{key(), {1008, 2007}, 0}],
        starts(E2)
    ).

failing_batch_arms_one_timer(_Config) ->
    %% Every range failing at once must arm a single retry timer: one per
    %% failure would drive a retry pass each and multiply the backoff.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    {S, Timers} = lists:foldl(
        fun({Start, _End}, {Acc, TimerAcc}) ->
            {Acc1, Effects} = fail(Acc, 0, Start, slow_down),
            {Acc1, TimerAcc ++ [E || {set_timer, _, _} = E <- Effects]}
        end,
        {S0, []},
        fragment_ranges(S0, 0)
    ),
    ?assertEqual([{set_timer, fault, 1000}], Timers),
    %% The one retry puts every failed range back in flight.
    {S1, E} = retry(S, fault),
    ?assertEqual(4, length([X || {start_request, _, _, _, _} = X <- E])),
    %% One fault failed four ranges but cost one doubling, not four. Doubling per
    %% range would put the next round at 16s (or the 30s cap) after a single
    %% blip, most of a read deadline spent waiting on nothing.
    {_S2, E2} = fail(S1, 0, slow_down),
    ?assertEqual([{set_timer, fault, 2000}], [X || {set_timer, _, _} = X <- E2]).

fully_delivered_range_failing_before_fin_is_dropped(_Config) ->
    %% A range can deliver every byte it owes and still be in flight, waiting on
    %% the frame that closes it. If it then fails there is nothing to retry:
    %% restarting it at the last flushed byte would leave `range_start` one past
    %% `range_end`, which is both a backwards range to ask S3 for and, because
    %% ranges are contiguous, a duplicate of its successor's key - so the
    %% successor's bytes would be routed to the dead request and dropped.
    {S0, _} = pipelined_state(#{max_memory => 16_000, max_depth => 4}),
    ?assertEqual([{8, 1007}, {1008, 2007}, {2008, 3007}, {3008, 4007}], fragment_ranges(S0, 0)),
    %% The whole first range arrives, but the response does not close.
    {S1, _} = deliver(S0, 0, 8, pattern(8, 1000), continue),
    {S2, E2} = fail(S1, 0, 8, connection_error),
    %% Nothing failed to arrive, so nothing is re-requested and no backoff runs.
    %% The depth slot it held is freed, which lets the frontier extend.
    ?assertEqual([], [X || {set_timer, _, _} = X <- E2]),
    ?assertEqual([{1008, 2007}, {2008, 3007}, {3008, 4007}, {4008, 5007}], fragment_ranges(S2, 0)),
    %% The successor's bytes still reach the buffer, and the read is served.
    {S3, _} = deliver(S2, 0, 1008, pattern(1008, 1000), done),
    {_S4, E4} = read(S3, 8, 2000),
    ?assertEqual([{reply, {ok, pattern(8, 2000)}}], replies(E4)).

open_range_keeps_flushing_its_successors(_Config) ->
    %% The same range that owes nothing while its closing frame is outstanding,
    %% but left in the queue rather than failed. It stays at the head of its
    %% fragment, and the requests behind it flush past it - which moves the
    %% buffer's end beyond the byte that range flushed up to. Deciding whether
    %% the head can flush by comparing those two positions therefore called it
    %% blocked from that moment on, and since a blocked head skips the rest of
    %% its fragment's queue, no byte of the fragment could ever reach the buffer
    %% again. Reads stalled until the deadline, and the closing frame arriving
    %% did not release them: the head was just as blocked once complete.
    {S0, _} = pipelined_state(#{max_memory => 16_000, max_depth => 4}),
    ?assertEqual([{8, 1007}, {1008, 2007}, {2008, 3007}, {3008, 4007}], fragment_ranges(S0, 0)),
    %% The head delivers everything it owes without closing, and its successor
    %% flushes past it.
    {S1, _} = deliver(S0, 0, 8, pattern(8, 1000), continue),
    {S2, _} = deliver(S1, 0, 1008, pattern(1008, 1000), done),
    ?assertEqual(
        [{8, 1007}, {2008, 3007}, {3008, 4007}, {4008, 5007}], fragment_ranges(S2, 0)
    ),
    %% Everything after it must still flush, on this delivery and on the next.
    {S3, _} = deliver(S2, 0, 2008, pattern(2008, 1000), done),
    {S4, E4} = read(S3, 8, 3000),
    ?assertEqual([{reply, {ok, pattern(8, 3000)}}], replies(E4)),
    %% Closing the head at last drops it and leaves the queue readable.
    {S5, _} = deliver(S4, 0, 8, <<>>, done),
    ?assertEqual([], [R || {_, 8, 1007} = R <- outstanding_ranges(S5)]),
    {S6, _} = deliver(S5, 0, 3008, pattern(3008, 1000), done),
    {_S7, E7} = read(S6, 3008, 1000),
    ?assertEqual([{reply, {ok, pattern(3008, 1000)}}], replies(E7)).

open_range_does_not_pull_the_frontier_back(_Config) ->
    %% Where the next range starts cannot be read off the queue alone. A range
    %% that owes nothing stays queued until its closing frame arrives while the
    %% ranges behind it flush and are dropped, so the highest range end left in
    %% the queue can sit *below* the buffer's end. Taking the queue's answer
    %% then walked the frontier backwards and re-requested bytes the buffer
    %% already held - and that duplicate could never flush (its start is behind
    %% the buffer's end for good), so it wedged the queue for the rest of the
    %% fragment on top of wasting the fetch.
    %% `memory_ceiling/1` bounds buffered and in-flight bytes together, so the
    %% reach this case needs is stated as that whole bound rather than as the
    %% buffered half; concurrency is pinned so the budget does not derive it.
    {S0, _} = pipelined_state(#{max_memory => 12_000, max_depth => 4, inflight_initial => 2}),
    ?assertEqual([{8, 1007}, {1008, 2007}], fragment_ranges(S0, 0)),
    %% The head owes nothing but stays open; its successor delivers, flushes
    %% past it and is dropped. The queue now ends at 1007, the buffer at 2008,
    %% and the read that flush serves frees the window for the next range. That
    %% range must start at the buffer's end, not after the stale queue entry -
    %% asking for 1008 again would re-fetch bytes the buffer already holds.
    {S1, _} = deliver(S0, 0, 8, pattern(8, 1000), continue),
    {S2, _} = deliver(S1, 0, 1008, pattern(1008, 1000), done),
    %% What matters is where the new ranges start: the frontier is at the
    %% buffer's end, so nothing asks for 1008 again. The open range holds no
    %% concurrency slot - it owes nothing - so the target's room goes to ranges
    %% that can still fetch something.
    ?assertEqual([{8, 1007}, {2008, 3007}, {3008, 4007}], fragment_ranges(S2, 0)),
    %% The consumer walks through the buffered bytes, pulling the frontier along
    %% behind it - always forwards, never back over what is buffered.
    {S3, E3} = read(S2, 8, 1000),
    ?assertEqual([{reply, {ok, pattern(8, 1000)}}], replies(E3)),
    {S4, E4} = read(S3, 1008, 1000),
    ?assertEqual([{reply, {ok, pattern(1008, 1000)}}], replies(E4)),
    {S5, _} = read(S4, 2008, 1000),
    ?assertEqual([{8, 1007}, {2008, 3007}, {3008, 4007}], fragment_ranges(S5, 0)),
    %% And it flushes, so the fragment stays readable.
    {S6, _} = deliver(S5, 0, 2008, pattern(2008, 1000), done),
    {_S7, E7} = read(S6, 2008, 1000),
    ?assertEqual([{reply, {ok, pattern(2008, 1000)}}], replies(E7)).

short_completion_refetches_the_gap(_Config) ->
    %% A response that ends before its range does must not leave a hole: the
    %% missing bytes are requested again, and the ranges queued behind it keep
    %% the bytes they have already received.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    {S1, _} = deliver(S0, 0, 1008, pattern(1008, 1000), done),
    {S2, _} = deliver(S1, 0, 8, pattern(8, 400), done),
    %% The delivered prefix is complete and already in the buffer, so what is
    %% left in the queue is the gap ahead of the untouched successors - including
    %% the one whose bytes have arrived but cannot flush until the gap closes.
    %% The prefix also serves the pending read, and the window that read frees
    %% goes into a new range at the frontier.
    ?assertEqual(
        [{408, 1007}, {1008, 2007}, {2008, 3007}, {3008, 4007}, {4008, 5007}],
        fragment_ranges(S2, 0)
    ),
    %% Filling the gap releases the bytes staged behind it too.
    {S3, _} = deliver(S2, 0, 408, pattern(408, 600), done),
    {_S4, E4} = read(S3, 8, 2000),
    ?assertEqual([{reply, {ok, pattern(8, 2000)}}], replies(E4)).

short_completion_at_the_frontier_refetches_the_gap(_Config) ->
    %% The same hole, but in the last range of a fragment, with the window
    %% already full of the next fragment's prefetch. Leaving the gap to the
    %% frontier does not work here: `extend_frontier/1` is window-gated and a
    %% short completion frees only the bytes that never came, so a response
    %% short by less than one request leaves no room to ask for them again. The
    %% hole would then never close - the fragment can never be read to its end,
    %% so the transition that would free the next fragment's bytes can never
    %% happen either - and every read behind it would stall until the deadline.
    FragRef = frag_ref(0, 2000, 42),
    Iterator = mock_iterator([{0, 2000, 42}, {100, 100_000, 43}]),
    %% `memory_ceiling/1` bounds buffered and in-flight bytes together, so the
    %% reach this case needs is stated as that whole bound, not the buffered
    %% half.
    Opts = #{
        request_size => 1000,
        max_memory => 10_000,
        max_depth => 8,
        inflight_initial => 3
    },
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    %% Three requests in flight, which is more than covers the fragment.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 3000),
    ?assertEqual([{8, 1007}, {1008, 2007}], fragment_ranges(S1, 0)),
    {S2, _} = deliver(S1, 0, 8, pattern(8, 1000), done),
    %% Serving a read advances the consumer, which frees window for the spill
    %% into the next fragment. The window is now full and every byte of the
    %% current fragment has been asked for.
    {S3, _} = read(S2, 1000, 8),
    ?assertEqual([{8, 1007}, {1008, 2007}], fragment_ranges(S3, 100)),
    %% The fragment's last range comes back one byte short.
    {S4, E4} = deliver(S3, 0, 1008, pattern(1008, 999), done),
    ?assertEqual([{2007, 2007}], fragment_ranges(S4, 0)),
    ?assertEqual(
        [{key(), {2007, 2007}, 0}],
        starts(E4)
    ),
    %% The byte arrives and the fragment can be read to its end.
    {S5, _} = deliver(S4, 0, 2007, pattern(2007, 1), done),
    {_S6, E6} = read(S5, 1008, 1000),
    ?assertEqual([{reply, {ok, pattern(1008, 1000)}}], replies(E6)).

empty_completion_backs_off(_Config) ->
    %% A response that closes without a byte would otherwise be re-issued
    %% immediately, spinning against whatever is answering that way.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    {S1, E1} = deliver(S0, 0, 8, <<>>, done),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E1]),
    ?assertEqual([], [E || {start_request, _, _, _, _} = E <- E1]),
    ?assertEqual({8, 1007}, hd(fragment_ranges(S1, 0))).

over_delivery_is_clipped(_Config) ->
    %% A backend that answers with more than the range asked for must not push
    %% this request's bytes over its successor's range and have them appended
    %% twice.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    {S1, _} = deliver(S0, 0, 8, pattern(8, 2500), done),
    {S2, _} = deliver(S1, 0, 1008, pattern(1008, 1000), done),
    {_S3, E3} = read(S2, 8, 2000),
    ?assertEqual([{reply, {ok, pattern(8, 2000)}}], replies(E3)).

stale_data_for_dropped_range_is_ignored(_Config) ->
    %% A range cancelled by a read deadline can still have frames in flight.
    %% Appending those bytes would corrupt the buffer's addressing.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    {S1, _} = read(S0, 8, 100),
    {S2, E2} = rabbitmq_stream_s3_remote_reader_core:step(S1, deadline_expired),
    ?assertMatch(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {error, timeout}}], E2
    ),
    ?assertEqual([], fragment_ranges(S2, 0)),
    {S3, E3} = deliver(S2, 0, 1008, pattern(1008, 1000), done),
    ?assertEqual([], replies(E3)),
    %% The reader refills from the end of the buffer it kept - here the position
    %% it started at, since nothing had been delivered - and keeps nothing of the
    %% stale range, so a read still has to wait.
    ?assertMatch([{?SEGMENT_HEADER_B, _} | _], fragment_ranges(S3, 0)),
    {_S4, E4} = read(S3, 8, 100),
    ?assertEqual([], replies(E4)).

spill_reaches_past_one_fragment(_Config) ->
    %% The frontier spills into each next fragment as the one before it is fully
    %% spoken for, and keeps going while the budget and the depth cap allow.
    %% Without this, reach at a fragment's tail would be one fragment and a
    %% budget larger than a fragment would have nowhere to go.
    FragRef = frag_ref(0, 500, 42),
    Iterator = mock_iterator([{0, 500, 42}, {100, 500, 43}, {200, 500, 44}]),
    Opts = #{request_size => 1000, max_memory => 2_000_000, max_depth => 32},
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    %% The placement pass stays inside the current fragment
    %% (`placement_pass_does_not_look_ahead`); the read that follows spills.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 3000),
    ?assertEqual([{8, 507}], fragment_ranges(S1, 0)),
    ?assertEqual([{8, 507}], fragment_ranges(S1, 100)),
    ?assertEqual([{8, 507}], fragment_ranges(S1, 200)).

spill_stops_at_the_lookahead_cap(_Config) ->
    %% `max_lookahead` bounds the walk. At 1 the reader holds exactly one
    %% prefetched fragment. The window here leaves room for a third, so the queue
    %% stopping at the second is the cap's doing rather than the window's.
    FragRef = frag_ref(0, 500, 42),
    Iterator = mock_iterator([{0, 500, 42}, {100, 500, 43}, {200, 500, 44}]),
    Opts = #{
        request_size => 1000, max_memory => 2_000_000, max_depth => 32, max_lookahead => 1
    },
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 3000),
    ?assertEqual([{8, 507}], fragment_ranges(S1, 0)),
    ?assertEqual([{8, 507}], fragment_ranges(S1, 100)),
    ?assertEqual([], fragment_ranges(S1, 200)).

become_local_answers_the_pending_read(_Config) ->
    %% The become_local reply answers the read, so it has to be cleared with it.
    %% Left pending, a frame still in flight steps `try_serve/1` for a read that
    %% has already been answered: a second reply the shell drops, and a hit or a
    %% miss counted for a read that no longer exists.
    FragRef = frag_ref(0, 2000, 42),
    Iterator = mock_iterator([{0, 2000, 42}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator),
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 1500),
    {S2, E2} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {iterator_refreshed, end_of_manifest}
    ),
    ?assertMatch([{become_local, 0}], [R || {reply, R} <- E2]),
    %% A frame for a range the transition dropped, arriving after the reply. It
    %% is stale, but the reader is still fetching until the shell stops it, so
    %% the pass issues a range for the reset buffer.
    {S3, E3} = deliver(S2, 0, ?SEGMENT_HEADER_B, pattern(8, 100), done),
    ?assertMatch([_ | _], starts(E3)),
    %% Which then delivers enough to serve the read. This is where a read left
    %% pending is answered a second time, and counted as a hit, long after it
    %% was replied to.
    {_S4, E4} = deliver(S3, 0, ?SEGMENT_HEADER_B, pattern(8, 2000), done),
    ?assertEqual([], [E || {reply, _} = E <- E4]),
    ?assertEqual([], [E || {observe, _, _} = E <- E4]).

become_local_does_not_advance_the_iterator(_Config) ->
    %% Nothing reads the answer: the reply hands the consumer to the local tier
    %% and the shell stops the reader. Advancing the iterator to get it can cost
    %% a synchronous group GET.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_groups([{0, 2000, 42}], [{2000, 1000, 7}], Fetches),
    {S0, _} = init(stream_id(), frag_ref(0, 2000, 42), ?SEGMENT_HEADER_B, Iterator),
    ?assertEqual(0, counters:get(Fetches, 1)),
    {_S1, _} = rabbitmq_stream_s3_remote_reader_core:step(
        S0, {iterator_refreshed, end_of_manifest}
    ),
    ?assertEqual(0, counters:get(Fetches, 1)).

window_ceiling_below_the_request_size_is_clamped(_Config) ->
    %% `prefetch_max_memory` and `prefetch_request_size` are independent settings
    %% with no schema to reject a ceiling below the floor. Unclamped, every byte
    %% bound derived from the ceiling falls below one request and the reader can
    %% never issue.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    Opts = #{request_size => 1000, max_memory => 200},
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    ?assert(rabbitmq_stream_s3_remote_reader_core:fetch_ceiling(S0) >= 1000),
    ?assert(rabbitmq_stream_s3_remote_reader_core:memory_ceiling(S0) >= 1000),
    ?assertMatch([_ | _], fragment_ranges(S0, 0)).

next_fragment_404_refresh_reuses_the_peek(_Config) ->
    %% Deciding which offset to refresh past means naming the fragment that
    %% 404'd, which is the one the look-ahead already resolved - it is why the
    %% reader asked for it. Asking the iterator again spends a second group GET
    %% inside the core, blocking the reader while the caller's deadline burns.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_groups([{0, 500, 42}], [{100, 500, 43}], Fetches),
    {S0, _} = init(stream_id(), frag_ref(0, 500, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 1000
    }),
    %% The read spills into the next fragment, which resolves the peek.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 50),
    ?assertEqual(1, counters:get(Fetches, 1)),
    %% That prefetch 404s, and the consumer then reads past the current
    %% fragment, which is what asks for the refresh.
    {S2, _} = fail(S1, 100, not_found),
    S3 = serve_all(S2, 0),
    {_S4, E} = read(S3, ?SEGMENT_HEADER_B + 500, 50),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 100}}], [
        Eff
     || {refresh_iterator, _} = Eff <- E
    ]),
    ?assertEqual(1, counters:get(Fetches, 1)).

placement_pass_does_not_look_ahead(_Config) ->
    %% `init/5` runs in the consumer process - the shell calls it from
    %% `gen_server:init/1`, and `gen_server:start/3` holds the consumer until it
    %% returns - so the placement pass must not resolve the next-fragment peek:
    %% that descends into a group object, which is a synchronous S3 GET. A
    %% consumer attaching to a fragment shorter than one request is the case
    %% that reaches it: the current fragment is fully spoken for by the first
    %% range, so the frontier is ready to spill.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_groups([{0, 100, 42}], [{2000, 1000, 7}], Fetches),
    {S0, E0} = init(stream_id(), frag_ref(0, 100, 42), ?SEGMENT_HEADER_B, Iterator),
    ?assertEqual(0, counters:get(Fetches, 1)),
    ?assertEqual([0], [F || {start_request, _, _, _, F} <- E0]),
    %% The first read is what spills, from the reader process.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 50),
    ?assertEqual(1, counters:get(Fetches, 1)),
    ?assertMatch([{0, _, _}, {2000, _, _}], outstanding_ranges(S1)).

next_fragment_flushes_while_current_range_streams(_Config) ->
    %% Each fragment's queue is independent. A current-fragment range that is
    %% still streaming blocks only the ranges behind it in its own fragment; the
    %% prefetched next fragment must keep filling its own buffer rather than
    %% holding its bytes staged until the current fragment closes.
    FragRef = frag_ref(0, 2000, 42),
    Iterator = mock_iterator([{0, 2000, 42}, {100, 100_000, 43}]),
    %% `memory_ceiling/1` bounds buffered and in-flight bytes together, so the
    %% reach this case needs is stated as that whole bound, not the buffered
    %% half.
    Opts = #{
        request_size => 1000,
        max_memory => 16_000,
        max_depth => 8,
        inflight_initial => 4
    },
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    %% Four requests in flight reach past the current fragment, so the frontier
    %% spills into the next one.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 3000),
    {S2, _} = read(S1, ?SEGMENT_HEADER_B, 3000),
    ?assertEqual([{8, 1007}, {1008, 2007}], fragment_ranges(S2, 0)),
    ?assertEqual([{8, 1007}, {1008, 2007}], fragment_ranges(S2, 100)),
    %% The current fragment's head range is still streaming.
    {S3, _} = deliver(S2, 0, 8, pattern(8, 500), continue),
    %% The next fragment's head range completes. Its bytes reach the prefetch
    %% buffer, so the request is done with and leaves the queue.
    {S4, _} = deliver(S3, 100, 8, pattern(8, 1000), done),
    %% Its head has left the queue, which is the point: the bytes went to the
    %% prefetch buffer rather than staying staged behind a current-fragment
    %% range that is still streaming.
    ?assertEqual([{1008, 2007}, {2008, 3007}], fragment_ranges(S4, 100)),
    ?assertEqual([{8, 1007}, {1008, 2007}], fragment_ranges(S4, 0)).

served_read_frees_its_bytes_from_the_budget(_Config) ->
    %% The byte budget bounds how far ahead of the *consumer* the reader fetches,
    %% so the bytes a read carries away stop counting against it the moment they
    %% are served.
    FragRef = frag_ref(0, 100_000_000, 42),
    Iterator = mock_iterator([{0, 100_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 1000,
        max_memory => 2_000,
        max_depth => 32,
        inflight_initial => 1
    }),
    ?assertEqual([{8, 1007}], fragment_ranges(S0, 0)),
    %% One range answered in full. Fetching does not consult the buffer, so
    %% the next range issues on it even though nobody has read a byte yet.
    {S1, E1} = deliver(S0, 0, pattern(8, 1000), done),
    ?assertEqual([{key(), {1008, 2007}, 0}], starts(E1)),
    ?assertEqual({1000, 1000, 1}, load(S1)),
    %% Reading half the buffered bytes stops them counting the moment they are
    %% served. Measuring from the start of the last read instead held a read's
    %% worth shut until the next one arrived.
    {S2, E2} = read(S1, ?SEGMENT_HEADER_B, 500),
    ?assertEqual([{reply, {ok, pattern(?SEGMENT_HEADER_B, 500)}}], replies(E2)),
    ?assertEqual({1000, 500, 1}, load(S2)).

%% Derives the concurrency target from the byte reach a case asks for, so each
%% does not have to state both. The search is off for the same reason: these
%% cases are about what the reader does with a given concurrency, not how it
%% arrives at one.
with_window_concurrency(Opts) ->
    RequestSize = maps:get(request_size, Opts, 4_194_304),
    Reach = maps:get(max_memory, Opts, 67_108_864) div 2,
    Derived = max(1, Reach div RequestSize),
    Opts#{
        inflight_initial => maps:get(inflight_initial, Opts, Derived),
        auto_tune => maps:get(auto_tune, Opts, false)
    }.

%% A reader with several ranges of one fragment outstanding.
%%
%% The reads are small on purpose: a large one raises the fetch ceiling to its
%% own size (see `fetch_ceiling/1`), which would mean these tests observed a
%% frontier set by the read rather than by the budget they are about.
pipelined_state(Opts) ->
    FragRef = frag_ref(0, 100_000_000, 42),
    Iterator = mock_iterator([{0, 100_000_000, 42}]),
    {S0, _} = init(
        stream_id(),
        FragRef,
        ?SEGMENT_HEADER_B,
        Iterator,
        with_window_concurrency(maps:merge(#{request_size => 1000}, Opts))
    ),
    lists:foldl(
        fun(_, {Acc, _}) -> read(Acc, ?SEGMENT_HEADER_B, 100) end,
        {S0, []},
        lists:seq(1, 10)
    ).

key() ->
    rabbitmq_stream_s3:fragment_key(stream_id(), 0, 42).

exponential_backoff_caps_at_max(_Config) ->
    %% Repeated errors double the delay up to 30_000ms max.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Fire enough errors to exceed 30s cap: 1000, 2000, 4000, 8000, 16000, 32000→30000
    {S1, [{set_timer, fault, 1000}]} = fail_then_retry(S0, 0, slow_down),
    {S2, [{set_timer, fault, 2000}]} = fail_then_retry(S1, 0, slow_down),
    {S3, [{set_timer, fault, 4000}]} = fail_then_retry(S2, 0, slow_down),
    {S4, [{set_timer, fault, 8000}]} = fail_then_retry(S3, 0, slow_down),
    {S5, [{set_timer, fault, 16000}]} = fail_then_retry(S4, 0, slow_down),
    %% Next would be 32000 but capped at 30000.
    {_S6, [{set_timer, fault, 30000}]} = fail_then_retry(S5, 0, slow_down),
    ok.

fatal_error_emits_stop(_Config) ->
    %% A non-retryable error reports the reason (for log + metric) and then
    %% stops. The report effect must precede stop so the shutdown is not silent.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    {_S1, Effects} = fail(S0, 0, {unexpected, boom}),
    ?assertEqual([{fatal_error, {unexpected, boom}}, stop], Effects).

fatal_error_reports_reason_before_stop(_Config) ->
    %% The real-world trigger: a 403 AccessDenied (e.g. credential/policy
    %% change) mid-read. The reason must be carried in the report effect so
    %% the shell can log it and bump the fatal-error metric, rather than the
    %% reader stopping silently.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    {_S1, Effects} = fail(S0, 0, access_denied),
    ?assertEqual([{fatal_error, access_denied}, stop], Effects).

multi_chunk_data_accumulation(_Config) ->
    %% Data arrives in 3 chunks (continue, continue, done). Read served after all arrive.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Issue read first.
    {S1, _} = rabbitmq_stream_s3_remote_reader_core:step(S0, {read, 64, 300, chunk_boundary}),
    %% Data arrives in 3 pieces of 100 bytes each.
    Chunk = binary:copy(<<$A>>, 100),
    {S2, E1} = deliver(S1, 0, Chunk, continue),
    ?assertEqual([], replies(E1)),
    {S3, E2} = deliver(S2, 0, Chunk, continue),
    ?assertEqual([], replies(E2)),
    {_S4, E3} = deliver(S3, 0, Chunk, done),
    Replies = replies(E3),
    ?assertMatch([{reply, {ok, _}}], Replies),
    [{reply, {ok, ResultData}}] = Replies,
    ?assertEqual(300, byte_size(ResultData)).

%% ------------------------------------------------------------------
%% Fragment navigation tests
%% ------------------------------------------------------------------

retryable_error_preserves_co_pending_request(_Config) ->
    %% A retryable request error must put back only the failed range, leaving
    %% every co-pending request in flight. Wiping them orphaned a live request:
    %% the core forgot it, the retry re-issued it, the shell overwrote the
    %% still-live original, and the pooled connection leaked. Here fragment 0's
    %% range and the prefetch of fragment 100 are both in flight; an error on 0
    %% must leave 100 untouched, so the retry does not duplicate it.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 500, 43}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% The first read spills the frontier into fragment 100, so both are in
    %% flight when the error arrives.
    {S1, E1} = read(S0, 64, 50),
    ?assertMatch([{_, _, 100}], [{K, R, F} || {start_request, _, K, R, F} <- E1, F =:= 100]),
    %% Fragment 0's request errors (retryable); only its range is put back.
    {S2, _} = fail(S1, 0, slow_down),
    ?assertEqual([{?SEGMENT_HEADER_B, ?SEGMENT_HEADER_B + 500 - 1}], fragment_ranges(S2, 100)),
    %% On retry, the surviving prefetch of fragment 100 must NOT be re-issued.
    {_S3, E3} = retry(S2, fault),
    ?assertEqual([0], [F || {start_request, _, _, _, F} <- E3]).

prefetch_next_fragment_triggered(_Config) ->
    %% Once every byte of the current fragment has been asked for, the frontier
    %% spills into the next fragment rather than waiting for the current one to
    %% arrive first. Fragment 0 is 200 bytes, so one request covers it and the
    %% first read's pass issues the prefetch.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 500, 43}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    {_S1, Effects} = read(S0, 64, 50),
    NextRequests = [R || {start_request, _, _, R, F} <- Effects, F =:= 100],
    %% The range is clamped to the next fragment's own data region. Asking past
    %% it (the old behaviour) would draw a short response that, under the
    %% re-request rule for short completions, could never be satisfied.
    ?assertEqual([{?SEGMENT_HEADER_B, ?SEGMENT_HEADER_B + 500 - 1}], NextRequests).

fragment_transition_without_prefetch_awaits(_Config) ->
    %% When next fragment data is not yet available, core awaits (no reply).
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 500, 43}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Fill current fragment but do NOT provide next fragment data.
    Data = binary:copy(<<0>>, 200),
    {S1, _} = deliver(S0, 0, Data, done),
    %% Read past end of current fragment.
    {_S2, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {read, 264, 50, chunk_boundary}
    ),
    %% No reply — awaiting next fragment data.
    Replies = replies(Effects),
    ?assertEqual([], Replies).

read_at_exact_fragment_boundary(_Config) ->
    %% Read at offset == SEGMENT_HEADER_B + FragSize triggers transition.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 500, 43}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Fill current + prefetch next.
    Data = binary:copy(<<0>>, 200),
    {S1, _} = deliver(S0, 0, Data, done),
    NextData = binary:copy(<<1>>, 500),
    {S2, _} = deliver(S1, 100, NextData, done),
    %% Read at exactly 64 + 200 = 264 (the boundary).
    {_S3, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S2, {read, 264, 50, chunk_boundary}
    ),
    ?assertMatch([{reply, {next_fragment, 100}} | _], Effects).

mid_fragment_init_position(_Config) ->
    %% When init position > SEGMENT_HEADER_B, first request starts at that position.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    MidPos = 5000,
    {_S0, Effects} = init(stream_id(), FragRef, MidPos, Iterator),
    ?assertMatch([{start_request, _, _, {5000, _}, 0}], Effects).

fragment_404_advances_to_next_fragment(_Config) ->
    %% 404 on current fragment → refresh_iterator → iterator_refreshed with
    %% next fragment → reply with next_fragment + new request started.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}, {500, 2_000_000, 99}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Issue read, then 404.
    {S1, _} = rabbitmq_stream_s3_remote_reader_core:step(S0, {read, 64, 100, chunk_boundary}),
    {S2, [{cancel_requests, all}, {refresh_iterator, #fragment_ref{offset = 0}}]} = fail(
        S1, 0, not_found
    ),
    %% Shell refreshes iterator past offset 0. The iterator's next entry
    %% is fragment 500. Build an iterator where next/1 returns fragment 500.
    Manifest500 = build_manifest([{500, 2_000_000, 99}]),
    GetGroupFun = fun(_) -> {error, not_found} end,
    NewIterator = rabbitmq_stream_s3_fragment_iterator:init(Manifest500, 0, GetGroupFun),
    {_S3, E1} = rabbitmq_stream_s3_remote_reader_core:step(S2, {iterator_refreshed, NewIterator}),
    %% Should reply with next_fragment and start a request for the new fragment.
    ?assertMatch(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {next_fragment, 500}} | _], E1
    ),
    Requests = [F || {start_request, _, _, _, F} <- E1],
    ?assertEqual([500], Requests).

retry_resets_delay_on_success(_Config) ->
    %% After backoff escalates, successful data resets delay to minimum.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Escalate: 1s, 2s, 4s.
    {S1, [{set_timer, fault, 1000}]} = fail_then_retry(S0, 0, slow_down),
    {S2, [{set_timer, fault, 2000}]} = fail_then_retry(S1, 0, slow_down),
    {S3, [{set_timer, fault, 4000}]} = fail_then_retry(S2, 0, slow_down),
    %% Data arrives successfully.
    Data = binary:copy(<<0>>, 1024),
    {S4, _} = deliver(S3, 0, Data, done),
    %% Next error should start back at 1000ms (reset).
    {_S5, [{set_timer, fault, 1000}]} = fail(S4, 0, slow_down),
    ok.

read_larger_than_buffer_awaits(_Config) ->
    %% Request more bytes than are buffered. Core awaits, does not crash or
    %% return partial data.
    FragRef = frag_ref(0, 10_000_000, 42),
    Iterator = mock_iterator([{0, 10_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Provide only 100 bytes.
    Data = binary:copy(<<0>>, 100),
    {S1, _} = deliver(S0, 0, Data, done),
    %% Request 5000 bytes at position 64. Only 100 available.
    {_S2, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {read, 64, 5000, chunk_boundary}
    ),
    %% No reply — awaiting more data. A new request may or may not be emitted
    %% (depends on whether one was already started when data arrived).
    Replies = replies(Effects),
    ?assertEqual([], Replies).

header_overread_capped_at_index_boundary(_Config) ->
    %% The log reader over-reads headers (64 + filter bytes). When the buffer
    %% extends past the index boundary, the core caps the returned data at
    %% the index start. SEGMENT_HEADER_B = 8, so IdxStartPos = 8 + FragSize.
    FragSize = 500,
    FragRef = frag_ref(0, FragSize, 42),
    Iterator = mock_iterator([{0, FragSize, 42}]),
    %% Start at position 8 (real SEGMENT_HEADER_B).
    {S0, _} = init(stream_id(), FragRef, 8, Iterator),
    %% Fill buffer to cover the full fragment data region (8 + 500 = 508).
    Data = binary:copy(<<0>>, FragSize),
    {S1, _} = deliver(S0, 0, Data, done),
    %% Read 200 bytes starting at position 400. IdxStartPos = 508.
    %% Requested end = 600 > EndPos = 508. Cap path fires.
    %% Final cap: min(508 - 8 - 400 + 8, 508 - 400) = min(108, 108) = 108.
    %% Actually: cap to EndPos - Offset = 508 - 400 = 108, then
    %% final clause: min(108, IdxStartPos - Offset) = min(108, 508 - 400) = 108.
    {_S2, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {read, 400, 200, chunk_boundary}
    ),
    Replies = replies(Effects),
    ?assertMatch([{reply, {ok, _}}], Replies),
    [{reply, {ok, ResultData}}] = Replies,
    ?assertEqual(108, byte_size(ResultData)).

tail_header_overread_below_guard_serves_remaining(_Config) ->
    %% Regression: a small final chunk at the fragment tail must still be
    %% served. The consumer over-reads a chunk header at the last chunk's
    %% boundary; when the remaining chunk data (plus index) is smaller than the
    %% over-read size, the read overshoots the buffered end. Because all chunk
    %% data is buffered (EndPos >= IdxStartPos), the core must cap at the index
    %% boundary and serve the remaining bytes, not await data that will never
    %% arrive (which hung the consumer until timeout).
    %%
    %% FragSize = 500, SEGMENT_HEADER_B = 8, so IdxStartPos = 508. Fill the full
    %% chunk-data region (EndPos = 508). Read at offset 460 (a last-chunk
    %% boundary leaving 48 bytes of chunk data) for a 64-byte header over-read:
    %% 460 + 64 = 524 > EndPos = 508, so the over-read branch fires. With the
    %% old `Offset + 64 =< EndPos` guard this awaited (524 > 508); now it serves
    %% the 48 remaining bytes (508 - 460).
    FragSize = 500,
    FragRef = frag_ref(0, FragSize, 42),
    Iterator = mock_iterator([{0, FragSize, 42}]),
    {S0, _} = init(stream_id(), FragRef, 8, Iterator),
    Data = binary:copy(<<0>>, FragSize),
    {S1, _} = deliver(S0, 0, Data, done),
    {_S2, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {read, 460, 64, chunk_boundary}
    ),
    Replies = replies(Effects),
    ?assertMatch([{reply, {ok, _}}], Replies),
    [{reply, {ok, ResultData}}] = Replies,
    ?assertEqual(48, byte_size(ResultData)).

next_fragment_404_triggers_refresh_iterator(_Config) ->
    %% Prefetch of next fragment returns 404. When the consumer reads past
    %% the current fragment, the core triggers a refresh_iterator past the
    %% 404'd fragment's offset.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 500, 43}]),
    {S0, _} = init(stream_id(), FragRef, 8, Iterator),
    %% Fill current fragment.
    Data = binary:copy(<<0>>, 200),
    {S1, _} = deliver(S0, 0, Data, done),
    %% Next fragment prefetch returns 404 (fragment 100, not current fragment 0).
    {S2, _} = fail(S1, 100, not_found),
    %% Read past end of current fragment. Next is not_found → refresh past offset 100.
    {_S3, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S2, {read, 208, 50, chunk_boundary}
    ),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 100}}], Effects).

stale_404_for_a_left_behind_fragment_keeps_the_prefetch(_Config) ->
    %% A 404 says something about the prefetch only if it is the prefetched
    %% fragment that 404'd. Acted on for a fragment the reader has just left
    %% behind at a transition, it marks the next fragment missing - and the read
    %% that follows then repositions the consumer past a fragment that is there.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 300, 43}, {200, 300, 44}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator),
    {S1, _} = deliver(S0, 0, binary:copy(<<0>>, 200), done),
    {S2, _} = deliver(S1, 100, binary:copy(<<1>>, 300), done),
    %% The consumer reads past fragment 0, so the reader moves onto 100 and
    %% leaves 0 behind.
    {S3, E3} = read(S2, ?SEGMENT_HEADER_B + 200, 50),
    ?assertMatch([{reply, {next_fragment, 100}} | _], E3),
    %% A 404 for the fragment left behind, from a range the transition dropped.
    {S4, _} = fail(S3, 0, ?SEGMENT_HEADER_B, not_found),
    %% Fragment 200 is still being prefetched, so reading past the current
    %% fragment awaits its bytes rather than refreshing the iterator past it.
    {S5, E5} = read(S4, ?SEGMENT_HEADER_B + 300, 50),
    ?assertEqual([], [E || {refresh_iterator, _} = E <- E5]),
    ?assertMatch([_ | _], fragment_ranges(S5, 200)),
    {_S6, E6} = deliver(S5, 200, binary:copy(<<2>>, 300), done),
    ?assertMatch([{next_fragment, 200} | _], [R || {reply, R} <- E6]).

not_found_beyond_the_nearest_prefetch_truncates_there(_Config) ->
    %% The look-ahead reaches past one fragment, so a 404 can land on one that is
    %% not the nearest. Everything at or past the hole goes - a fragment is
    %% reached only by walking the ones before it, so a range or a buffer beyond
    %% one that is gone is work nothing will ever collect - while the prefetch
    %% between the hole and the current fragment is left alone, and the consumer
    %% still moves onto it without a refresh.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 200, 43}, {200, 200, 44}, {300, 200, 45}]),
    Opts = #{request_size => 1000, max_memory => 2_000_000, max_depth => 32},
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    %% One request covers a whole fragment here, so one pass reaches all four.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 3000),
    ?assertMatch([_ | _], fragment_ranges(S1, 100)),
    ?assertMatch([_ | _], fragment_ranges(S1, 200)),
    ?assertMatch([_ | _], fragment_ranges(S1, 300)),
    %% Retention deleted fragment 200, two ahead of the one being read.
    {S2, _} = fail(S1, 200, not_found),
    ?assertMatch([_ | _], fragment_ranges(S2, 100)),
    ?assertEqual([], fragment_ranges(S2, 200)),
    ?assertEqual([], fragment_ranges(S2, 300)),
    %% Reading past the current fragment still moves onto 100 rather than
    %% refreshing: the hole is behind it, not at it.
    {S3, _} = deliver(S2, 0, binary:copy(<<0>>, 200), done),
    {S4, _} = deliver(S3, 100, binary:copy(<<1>>, 200), done),
    {S5, E5} = read(S4, ?SEGMENT_HEADER_B + 200, 50),
    ?assertEqual([], [E || {refresh_iterator, _} = E <- E5]),
    ?assertMatch([{next_fragment, 100}], [R || {reply, R} <- replies(E5)]),
    %% Reading past 100 is where the hole is met, and the iterator is refreshed
    %% past the fragment that actually 404'd.
    {_S6, E6} = read(S5, ?SEGMENT_HEADER_B + 200, 50),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 200}}], [
        E
     || {refresh_iterator, _} = E <- E6
    ]).

prefetch_404_full_recovery(_Config) ->
    %% Full cycle: prefetch of next fragment returns 404, consumer reads past
    %% current fragment, refresh returns a surviving fragment further ahead,
    %% consumer continues reading from that fragment.
    FragRef = frag_ref(0, 200, 42),
    %% Three fragments: 0, 100, 200. Fragment 100 will be deleted by retention.
    Iterator = mock_iterator([{0, 200, 42}, {100, 500, 43}, {200, 300, 44}]),
    {S0, _} = init(stream_id(), FragRef, 8, Iterator),
    %% Fill current fragment.
    Data = binary:copy(<<0>>, 200),
    {S1, _} = deliver(S0, 0, Data, done),
    %% Prefetch of fragment 100 returns 404.
    {S2, _} = fail(S1, 100, not_found),
    %% Consumer reads past current fragment → refresh_iterator.
    {S3, E1} = rabbitmq_stream_s3_remote_reader_core:step(
        S2, {read, 208, 50, chunk_boundary}
    ),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 100}}], E1),
    %% Shell provides a refreshed iterator starting at fragment 200.
    RefreshedManifest = build_manifest([{200, 300, 44}]),
    GetGroupFun = fun(_) -> {error, not_found} end,
    RefreshedIterator = rabbitmq_stream_s3_fragment_iterator:init(
        RefreshedManifest, 0, GetGroupFun
    ),
    {S4, E2} = rabbitmq_stream_s3_remote_reader_core:step(
        S3, {iterator_refreshed, RefreshedIterator}
    ),
    %% Core replies with next_fragment pointing to 200 and starts a request.
    ?assertMatch(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {next_fragment, 200}} | _], E2
    ),
    Requests = [F || {start_request, _, _, _, F} <- E2],
    ?assertEqual([200], Requests),
    %% Data arrives for fragment 200. Consumer can read from it.
    NextData = binary:copy(<<1>>, 300),
    {S5, _} = deliver(S4, 200, NextData, done),
    {_S6, E3} = rabbitmq_stream_s3_remote_reader_core:step(
        S5, {read, 8, 50, chunk_boundary}
    ),
    ?assertMatch([{reply, {ok, _}} | _], E3).

deadline_expired_replies_error_timeout(_Config) ->
    %% When the shell fires deadline_expired, the core replies {error, timeout}
    %% and clears the pending read.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Issue a read (pending, no data yet).
    {S1, _} = rabbitmq_stream_s3_remote_reader_core:step(S0, {read, 64, 100, chunk_boundary}),
    ?assertMatch({64, 100}, rabbitmq_stream_s3_remote_reader_core:pending(S1)),
    %% Deadline fires.
    {S2, Effects} = rabbitmq_stream_s3_remote_reader_core:step(S1, deadline_expired),
    ?assertMatch(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {error, timeout}}], Effects
    ),
    %% Pending is cleared.
    ?assertEqual(undefined, rabbitmq_stream_s3_remote_reader_core:pending(S2)).

deadline_expired_keeps_the_buffer_for_the_retry(_Config) ->
    %% The deadline drops what is in flight, not what has already been buffered:
    %% those bytes are a contiguous run of the current fragment that nothing in
    %% flight contributed to, so they are as valid after the deadline as before
    %% it. The log reader's retry restarts at the chunk header it last read,
    %% which is a read the buffer answers outright, and the frontier resumes at
    %% the buffer's end rather than at the fragment's first byte.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    {S1, _} = deliver(S0, 0, pattern(64, 5000), continue),
    {S2, E1} = read(S1, 64, 100),
    ?assertMatch([{reply, {ok, _}} | _], E1),
    %% A read past everything buffered is pending when the deadline fires.
    {S3, _} = read(S2, 5000, 1000),
    {S4, _} = rabbitmq_stream_s3_remote_reader_core:step(S3, deadline_expired),
    ?assertEqual([], outstanding_ranges(S4)),
    %% The retry re-reads the chunk header, behind the read that timed out.
    {S5, E5} = read(S4, 64, 100),
    ?assertEqual([{reply, {ok, pattern(64, 100)}}], replies(E5)),
    %% Nothing the consumer has already read through is fetched again.
    ?assertMatch([{5064, _} | _], fragment_ranges(S5, 0)),
    ?assertEqual([], [Range || {start_request, _, _, {Start, _} = Range, _} <- E5, Start < 5064]).

deadline_expired_at_a_fragment_boundary_refetches_nothing(_Config) ->
    %% The read that timed out was past the current fragment's data region,
    %% waiting on the next fragment's prefetch. The current fragment is fully
    %% buffered, so the retry has to ask for the next fragment - not walk the
    %% frontier back over the fragment the consumer has finished with, which is
    %% a whole `fragment_target_size` of refetching before the range the read is
    %% actually waiting on is even requested.
    FragRef = frag_ref(0, 2000, 42),
    Iterator = mock_iterator([{0, 2000, 42}, {100, 100_000, 43}]),
    Opts = #{request_size => 1000, max_memory => 8_000, max_depth => 8},
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    %% Buffer the fragment's whole data region: [8, 2008).
    {S1, _} = deliver(S0, 0, ?SEGMENT_HEADER_B, pattern(8, 1000), done),
    {S2, _} = read(S1, ?SEGMENT_HEADER_B, 1500),
    {S3, E3} = deliver(S2, 0, 1008, pattern(1008, 1000), done),
    ?assertEqual([{reply, {ok, pattern(8, 1500)}}], replies(E3)),
    %% The consumer reads past the fragment and waits on the transition.
    {S4, _} = read(S3, ?SEGMENT_HEADER_B + 2000, 100),
    {S5, _} = rabbitmq_stream_s3_remote_reader_core:step(S4, deadline_expired),
    {S6, E6} = read(S5, ?SEGMENT_HEADER_B + 2000, 100),
    ?assertEqual([], [F || {start_request, _, _, _, F} <- E6, F =:= 0]),
    ?assertEqual([], fragment_ranges(S6, 0)),
    ?assertMatch([{?SEGMENT_HEADER_B, _} | _], fragment_ranges(S6, 100)).

deadline_expired_disowns_the_retry_timer(_Config) ->
    %% The deadline drops every outstanding request, so the timer armed for them
    %% is no longer anyone's. Keeping it marked pending would silence
    %% `arm_retry/3` for the next read's failures, which would then wait out a
    %% timer armed for requests that no longer exist - up to `max_retry_delay_ms`
    %% of a 40s read deadline spent with nothing in flight.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    {S1, E1} = fail(S0, 0, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E1]),
    {S2, _} = rabbitmq_stream_s3_remote_reader_core:step(S1, deadline_expired),
    %% The next read starts a fresh request; failing it arms a timer again, at
    %% the reset minimum delay.
    {S3, _} = read(S2, 64, 100),
    {_S4, E4} = fail(S3, 0, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E4]).

deadline_expired_clears_a_failed_look_ahead(_Config) ->
    %% The `failed` look-ahead memo is cleared by exactly one thing, the fault
    %% clock (`clear_failed_peek/2`), and the deadline disowns that clock. Left
    %% behind, the memo is permanent: `arm_peek_retry/4` only arms when the peek
    %% has just turned `failed`, so an already-`failed` one arms nothing and
    %% nothing else clears it. The frontier would stop spilling into the next
    %% fragment for the rest of the current one - the stall `arm_peek_retry/4`
    %% exists to prevent, reached through the deadline instead.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_failing_group([{0, 1000, 42}], {2000, 0, 7}, Fetches),
    {S0, _} = init(stream_id(), frag_ref(0, 1000, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 4000
    }),
    %% The look-ahead fails and arms its round.
    {S1, E1} = read(S0, ?SEGMENT_HEADER_B, 50),
    ?assertEqual(1, counters:get(Fetches, 1)),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E1]),
    %% The deadline takes that clock away with everything else it disowns.
    {S2, _} = rabbitmq_stream_s3_remote_reader_core:step(S1, deadline_expired),
    %% The retry's read re-attempts the fetch rather than finding the memo stuck,
    %% and arms a fresh round when it fails again.
    {_S3, E3} = read(S2, ?SEGMENT_HEADER_B, 50),
    ?assertEqual(2, counters:get(Fetches, 1)),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E3]).

deadline_expired_keeps_an_answered_look_ahead(_Config) ->
    %% Only a failed peek goes. An answered one is the truth about an iterator
    %% the deadline does not touch, so re-resolving it would spend a group GET -
    %% synchronous, inside the core - on an answer already in hand.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_groups([{0, 1000, 42}], [{2000, 1000, 7}], Fetches),
    {S0, _} = init(stream_id(), frag_ref(0, 1000, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 4000
    }),
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 50),
    ?assertEqual(1, counters:get(Fetches, 1)),
    {S2, _} = rabbitmq_stream_s3_remote_reader_core:step(S1, deadline_expired),
    {S3, _} = read(S2, ?SEGMENT_HEADER_B, 50),
    ?assertEqual(1, counters:get(Fetches, 1)),
    %% The prefetch the deadline dropped is re-issued from the memo.
    ?assertMatch([{2000, _, _} | _], [R || {2000, _, _} = R <- outstanding_ranges(S3)]).

deadline_expired_cancels_the_retry_timers(_Config) ->
    %% Disowning the armed timers is not enough on its own. A stale one carries
    %% the delay it was armed with - up to `max_retry_delay_ms` - so it can land
    %% part-way through a *later* backoff round, release that round's ranges
    %% before the pause S3 asked for has elapsed, and clear the kind from
    %% `timers` so the round's own timer is then taken for a fresh one. The
    %% shell is told to cancel them.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    {S1, _} = read(S0, 64, 100),
    {S2, E2} = fail(S1, 0, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E2]),
    {_S3, E3} = rabbitmq_stream_s3_remote_reader_core:step(S2, deadline_expired),
    ?assertEqual(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {error, timeout}}], E3
    ).

deadline_expired_drops_the_prefetched_next_fragment(_Config) ->
    %% The deadline drops every outstanding request, so the bytes prefetched for
    %% the next fragment go with them: their own ranges are cancelled with the
    %% rest, but they keep counting against the buffer budget (`buffered/1`).
    %% Holding budget that nothing is left to fetch into is what wedges the
    %% reader - with the window at its ceiling nothing has room to be issued
    %% however many misses follow, so every later read waits out a deadline of
    %% its own.
    FragRef = frag_ref(0, 2000, 42),
    Iterator = mock_iterator([{0, 2000, 42}, {100, 100_000, 43}]),
    Opts = #{request_size => 1000, max_memory => 8_000, max_depth => 8},
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    %% The fetch budget reaches past what is left of the current fragment, so
    %% the frontier spills into the next one, whose head range then completes.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 3000),
    {S2, _} = read(S1, ?SEGMENT_HEADER_B, 3000),
    {S3, _} = deliver(S2, 100, 8, pattern(8, 1000), done),
    ?assertMatch({_, Buffered, _} when Buffered >= 1000, load(S3)),
    %% The deadline fires: nothing is in flight and nothing is buffered, so
    %% nothing may be counted against the window either.
    {S4, _} = rabbitmq_stream_s3_remote_reader_core:step(S3, deadline_expired),
    ?assertEqual({0, 0, 0}, load(S4)),
    %% The reader is not wedged: the next read fetches the current fragment
    %% again.
    {_S5, E5} = read(S4, ?SEGMENT_HEADER_B, 100),
    ?assertMatch([0 | _], [F || {start_request, _, _, _, F} <- E5]).

deadline_expired_keeps_a_404_next_fragment(_Config) ->
    %% A next fragment retention has deleted holds no bytes, so it costs the
    %% window nothing and is kept across the deadline: a 404 is durable, and
    %% forgetting it would spend another GET learning the same thing.
    FragRef = frag_ref(0, 2000, 42),
    Iterator = mock_iterator([{0, 2000, 42}, {100, 100_000, 43}]),
    Opts = #{request_size => 1000, max_memory => 8_000, max_depth => 8},
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 3000),
    {S2, _} = read(S1, ?SEGMENT_HEADER_B, 3000),
    {S3, _} = fail(S2, 100, 8, not_found),
    {S4, _} = rabbitmq_stream_s3_remote_reader_core:step(S3, deadline_expired),
    %% Reading past the current fragment asks for a manifest refresh rather than
    %% re-fetching the fragment that is known to be gone.
    {_S5, E5} = read(S4, ?SEGMENT_HEADER_B + 2000, 100),
    ?assertEqual([], [F || {start_request, _, _, _, F} <- E5, F =:= 100]),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 100}}], [
        E
     || {refresh_iterator, _} = E <- E5
    ]).

iterator_refresh_cancels_the_retry_timers(_Config) ->
    %% Refreshing the iterator rebuilds the core state from scratch, which
    %% resets both backoff delays and disowns the timers armed against the old
    %% fragment - the same reset `deadline_expired` performs, and the same
    %% hazard if a timer is left running: it would land part-way through a
    %% later round at the new fragment and release its ranges early.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 500, 43}]),
    {S0, _} = init(stream_id(), FragRef, 8, Iterator),
    %% Arm the fault timer, then 404 the fragment it was armed for.
    {S1, _} = read(S0, 8, 50),
    {S2, E2} = fail(S1, 0, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E2]),
    {S3, _} = fail(S2, 0, not_found),
    RefreshedIterator = rabbitmq_stream_s3_fragment_iterator:init(
        build_manifest([{100, 500, 43}]), 0, fun(_) -> {error, not_found} end
    ),
    {_S4, E4} = rabbitmq_stream_s3_remote_reader_core:step(
        S3, {iterator_refreshed, RefreshedIterator}
    ),
    ?assertMatch(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {next_fragment, 100}} | _], E4
    ).

fragment_404_emits_refresh_iterator(_Config) ->
    %% When the current fragment returns 404, the core emits
    %% {refresh_iterator, Fragment} to advance past the dead fragment.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Issue read, then 404 on current fragment.
    {S1, _} = rabbitmq_stream_s3_remote_reader_core:step(S0, {read, 64, 100, chunk_boundary}),
    {_S2, Effects} = fail(S1, 0, not_found),
    ?assertMatch([{cancel_requests, all}, {refresh_iterator, #fragment_ref{offset = 0}}], Effects).

known_404_fragment_is_not_refetched(_Config) ->
    %% Retention deleting the current fragment mid-read leaves the reader
    %% holding buffered bytes that still sit below the fragment's index
    %% boundary, so the fetch frontier still points into an object that is gone.
    %% The reads those bytes can serve must not restart the pipeline against it:
    %% each one would fire a whole `max_depth` of range GETs, and every 404 they
    %% earn wipes the queue and cancels the next fragment's prefetch with it.
    %% The refresh is driven by the first read that cannot be served.
    Opts = #{
        request_size => 1_000,
        max_depth => 8,
        max_memory => 2_000_000,
        inflight_initial => 2
    },
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}, {100, 1_000_000, 43}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator, Opts),
    [{Start, End} | _] = fragment_ranges(S0, 0),
    {S1, _} = read(S0, 64, 100),
    ?assertMatch([_, _], fragment_ranges(S1, 0)),
    %% The first range is answered in full, which serves the read and leaves
    %% the reader holding bytes below the fragment's index boundary.
    {S2, E2} = deliver(S1, 0, Start, pattern(Start, End - Start + 1), done),
    %% Whether the pass also queues more ranges is the budgets' business; what
    %% this cares about is that the read was answered.
    ?assertMatch([_ | _], [R || {reply, {ok, _}} = R <- E2]),
    %% The fragment is deleted. The range behind it 404s while no read is
    %% pending, so nothing refreshes the iterator yet.
    {S3, _} = fail(S2, 0, not_found),
    ?assertEqual([], outstanding_ranges(S3)),
    %% A read the buffer can still serve is served, and asks S3 for nothing.
    {S4, E4} = read(S3, 164, 100),
    ?assertMatch([_ | _], [R || {reply, {ok, _}} = R <- E4]),
    ?assertEqual([], [E || {start_request, _, _, _, _} = E <- E4]),
    ?assertEqual([], outstanding_ranges(S4)),
    %% The first read that cannot be served is what refreshes the iterator.
    {_S5, E5} = read(S4, End + 1, 100),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 0}}], E5).

last_fragment_404_no_pending_read_refreshes_past_current(_Config) ->
    %% Regression test for issue #193. When the current fragment is the last
    %% in the manifest and 404s while no read is pending, a subsequent read
    %% must not crash with {badmatch, end_of_manifest}. Instead it should
    %% emit {refresh_iterator, CurrentFragment}.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Partially fill buffer so the fragment has some data but not all.
    Data = binary:copy(<<0>>, 500),
    {S1, _} = deliver(S0, 0, Data, done),
    %% Read from buffered range succeeds (consuming the pending read slot).
    {S2, E1} = rabbitmq_stream_s3_remote_reader_core:step(S1, {read, 64, 100, chunk_boundary}),
    ?assertMatch([{reply, {ok, _}} | _], E1),
    %% Current fragment 404s while no read is pending.
    {S3, E2} = fail(S2, 0, not_found),
    %% No refresh_iterator emitted (pending = undefined).
    ?assertEqual([], [Eff || {refresh_iterator, _} = Eff <- E2]),
    %% A new read beyond the buffer triggers not_found_check_range.
    %% Before the fix, this crashed with {badmatch, end_of_manifest}.
    {_S4, E3} = rabbitmq_stream_s3_remote_reader_core:step(S3, {read, 600, 100, chunk_boundary}),
    ?assertMatch([{refresh_iterator, #fragment_ref{offset = 0}}], E3).

observe_effects_emitted_for_hit_miss_and_transition(_Config) ->
    %% Verify the core emits one `{observe, Kind, ReadSize}` effect per
    %% buffer hit, miss, and fragment transition. The shell increments
    %% Prometheus counters from these effects (see
    %% https://github.com/amazon-mq/rabbitmq-stream-s3/issues/175).
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}, {100, 500, 43}]),
    {S0, _} = init(stream_id(), FragRef, 8, Iterator),

    %% Read against an empty buffer emits a miss observation.
    {S1, MissEffects} = rabbitmq_stream_s3_remote_reader_core:step(
        S0, {read, 8, 100, chunk_boundary}
    ),
    ?assertEqual([{observe, miss}], [E || E = {observe, miss} <- MissEffects]),

    %% Data arrives, then a read against the buffered range emits a hit.
    Data = binary:copy(<<0>>, 200),
    {S2, _} = deliver(S1, 0, Data, done),
    {S3, HitEffects} = rabbitmq_stream_s3_remote_reader_core:step(
        S2, {read, 8, 100, chunk_boundary}
    ),
    ?assertEqual([{observe, hit}], [E || E = {observe, hit} <- HitEffects]),

    %% Pre-fetch the next fragment, then read past the current fragment's end
    %% to trigger a fragment transition observation.
    NextData = binary:copy(<<1>>, 200),
    {S4, _} = deliver(S3, 100, NextData, done),
    {_S5, TransEffects} = rabbitmq_stream_s3_remote_reader_core:step(
        S4, {read, 208, 50, chunk_boundary}
    ),
    ?assertEqual(
        [{observe, fragment_transition}], [E || E = {observe, fragment_transition} <- TransEffects]
    ).

%% The reasons a placement pass can stop, which the shell turns into one
%% Prometheus counter each. They partition the passes, so a share of them is
%% readable as "this is what governs this reader's bandwidth" - and each names
%% the one setting that would raise it. See the core's `room/1`.

%% Opts that put every bound out of reach but the one a case is about, so the
%% reason it asserts is the reason it arranged rather than whichever bound
%% happened to bind first.
stall_opts(Overrides) ->
    maps:merge(
        #{
            request_size => 1_000,
            max_memory => 20_000_000,
            max_depth => 8,
            inflight_initial => 8,
            auto_tune => false
        },
        Overrides
    ).

stalls(Effects) ->
    [Reason || {observe, {stall, Reason}} <- Effects].

every_placement_pass_reports_exactly_one_stall(_Config) ->
    %% The counters are only readable as shares if the passes they count are
    %% partitioned: a pass that reported twice, or not at all, makes every ratio
    %% drawn from them wrong by an unknown amount.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}, {100, 1_000_000, 43}]),
    {S0, InitEffects} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, stall_opts(#{})),
    %% Init is not a placement pass: it defers the look-ahead deliberately, so
    %% reporting `reach` for it would say the manifest ran out on a reader that
    %% has simply not looked yet.
    ?assertEqual([], stalls(InitEffects)),
    Start = range_start(S0, 0),
    {S1, E1} = deliver(S0, 0, Start, pattern(Start, 500), continue),
    ?assertMatch([_], stalls(E1)),
    %% A served read is a placement pass too: it frees the bytes it served from
    %% the window, which is exactly when there is new room to fetch into.
    {S2, E2} = read(S1, ?SEGMENT_HEADER_B, 100),
    ?assertMatch([_], stalls(E2)),
    {S3, E3} = rabbitmq_stream_s3_remote_reader_core:step(S2, {tune_tick, 200_000}),
    ?assertMatch([_], stalls(E3)),
    {_S4, E4} = retry(S3, fault),
    ?assertMatch([_], stalls(E4)).

serve_rate_measures_what_the_consumer_took(_Config) ->
    %% The serve rate is measured on bytes the consumer actually took, over the
    %% same sample as the fetch rate. Fetching without serving must not move it:
    %% a reader filling its buffer while the consumer reads nothing is exactly
    %% the case the pair exists to tell apart.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}, {100, 1_000_000, 43}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, stall_opts(#{})),
    Start = range_start(S0, 0),
    {S1, _} = deliver(S0, 0, Start, pattern(Start, 1_000), done),
    %% A sample with bytes fetched and none read: fetch moves, serve does not.
    {S2, _} = rabbitmq_stream_s3_remote_reader_core:step(S1, {tune_tick, 1_000_000}),
    ?assertEqual(1_000, rabbitmq_stream_s3_remote_reader_core:fetch_rate(S2)),
    ?assertEqual(0, rabbitmq_stream_s3_remote_reader_core:serve_rate(S2)),
    %% The consumer takes 500 bytes over the next second, and nothing is fetched.
    {S3, E3} = read(S2, ?SEGMENT_HEADER_B, 500),
    ?assertMatch([{reply, {ok, _}} | _], E3),
    {S4, _} = rabbitmq_stream_s3_remote_reader_core:step(S3, {tune_tick, 1_000_000}),
    ?assertEqual(500, rabbitmq_stream_s3_remote_reader_core:serve_rate(S4)),
    ?assertEqual(0, rabbitmq_stream_s3_remote_reader_core:fetch_rate(S4)),
    %% Each sample stands alone: the bytes just reported are not carried over.
    {S5, _} = rabbitmq_stream_s3_remote_reader_core:step(S4, {tune_tick, 1_000_000}),
    ?assertEqual(0, rabbitmq_stream_s3_remote_reader_core:serve_rate(S5)).

the_buffer_cannot_lock_fetching_out(_Config) ->
    %% The budget is partitioned, not shared. Shared, every delivered byte moved
    %% from committed to buffered and stayed there, so the buffer ratcheted up
    %% and the fetch side kept only what was left - measured on the rig as a
    %% buffer holding 424 MiB of a 512 MiB budget while concurrency sat at the
    %% 22 requests it had under a budget a quarter the size.
    %% Sized so a full buffer is most of the budget: with the buffer small
    %% against it, a ceiling that subtracted the buffer would still clear the
    %% target's worth and the case would pass either way.
    RequestSize = 1_000,
    Target = 8,
    Opts = stall_opts(#{
        request_size => RequestSize, max_memory => 20_000, inflight_initial => Target
    }),
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}, {100, 1_000_000, 43}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    %% Fetching is capped at min(target x request_size, half of max_memory); the
    %% buffer gets the rest.
    Fetch = rabbitmq_stream_s3_remote_reader_core:fetch_ceiling(S0),
    ?assertEqual(Target * RequestSize, Fetch),
    %% Fill the buffer without reading any of it.
    S1 = lists:foldl(
        fun({F, Start, _End}, S) ->
            element(1, deliver(S, F, Start, pattern(Start, RequestSize), done))
        end,
        S0,
        outstanding_ranges(S0)
    ),
    ?assert(rabbitmq_stream_s3_remote_reader_core:buffered(S1) > 0),
    %% Identical, not merely no lower: the ceiling does not read the buffer, so
    %% a bound the two shared would fail here rather than degrade quietly.
    ?assertEqual(Fetch, rabbitmq_stream_s3_remote_reader_core:fetch_ceiling(S1)).

the_fetch_ceiling_is_the_target_until_the_budget_is_smaller(_Config) ->
    %% Both terms of `min(target x request_size, max_memory div 2)`, either side
    %% of the crossover, so a change to either term is caught here.
    RequestSize = 1_000,
    MaxMemory = 128_000,
    Half = MaxMemory div 2,
    Ceiling = fun(Target) ->
        Opts = stall_opts(#{
            request_size => RequestSize,
            max_memory => MaxMemory,
            max_depth => Target,
            inflight_initial => Target
        }),
        FragRef = frag_ref(0, 1_000_000, 42),
        Iterator = mock_iterator([{0, 1_000_000, 42}, {100, 1_000_000, 43}]),
        {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
        ?assertEqual(0, rabbitmq_stream_s3_remote_reader_core:buffered(S0)),
        rabbitmq_stream_s3_remote_reader_core:fetch_ceiling(S0)
    end,
    %% Below the crossover the target decides, and the budget's spare room is
    %% not taken - the ceiling is flat in `max_memory` here.
    ?assertEqual(60 * RequestSize, Ceiling(60)),
    %% Above it the budget decides, however high the target goes.
    ?assertEqual(Half, Ceiling(Half div RequestSize + 1)),
    ?assertEqual(Half, Ceiling(1_000)).

stall_target_reported_when_the_concurrency_target_binds(_Config) ->
    %% The tuner's target is the bound. This is the healthy steady state at a
    %% settled target, and the one that says "raise the target" when it is not.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}, {100, 1_000_000, 43}]),
    Opts = stall_opts(#{max_depth => 8, inflight_initial => 1}),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    ?assertEqual(1, length(outstanding_ranges(S0))),
    %% The one range is still owing, so it holds the only slot the target allows.
    Start = range_start(S0, 0),
    {_S1, E1} = deliver(S0, 0, Start, pattern(Start, 100), continue),
    ?assertEqual([target], stalls(E1)).

stall_depth_reported_when_the_depth_cap_binds(_Config) ->
    %% `max_depth` bounds the reader's share of the connection pool, and it
    %% counts a request that has delivered every byte but not closed - which the
    %% concurrency target deliberately does not. So the depth cap binds while the
    %% target still has room exactly when responses are finishing but not
    %% closing, and it is the only bound that can report that.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}, {100, 1_000_000, 43}]),
    Opts = stall_opts(#{max_depth => 2, inflight_initial => 2}),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    [{Start, End}, _] = fragment_ranges(S0, 0),
    %% Fully delivered, not closed: out of the target's count, still in the
    %% depth cap's.
    {_S1, E1} = deliver(S0, 0, Start, pattern(Start, End - Start + 1), continue),
    ?assertEqual([depth], stalls(E1)).

stall_buffer_reported_when_the_consumer_is_behind(_Config) ->
    %% The memory ceiling is the one bound that is not about the fetch side at
    %% all, and the only one that may stop issuance outright: reaching it says
    %% the consumer is far enough behind that buffered and committed together
    %% have reached `max_memory`. Counted with the others, it is what stops a
    %% stalled consumer being read as a slow reader.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}, {100, 1_000_000, 43}]),
    Opts = stall_opts(#{
        request_size => 1_000, max_memory => 8_000, max_depth => 8, inflight_initial => 8
    }),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    %% Answer everything the reader asks for, round after round, and read none
    %% of it. The reserved share keeps it fetching until memory says stop.
    S1 = lists:foldl(
        fun(_, S) ->
            lists:foldl(
                fun({F, Start, End}, Acc) ->
                    element(1, deliver(Acc, F, Start, pattern(Start, End - Start + 1), done))
                end,
                S,
                outstanding_ranges(S)
            )
        end,
        S0,
        lists:seq(1, 8)
    ),
    ?assert(rabbitmq_stream_s3_remote_reader_core:buffered(S1) > 4_000),
    {_S2, E2} = rabbitmq_stream_s3_remote_reader_core:step(S1, {tune_tick, 200_000}),
    ?assertEqual([buffer], stalls(E2)).

stall_reach_reported_at_the_end_of_the_manifest(_Config) ->
    %% Budget left over and nothing to spend it on. No setting raises this, which
    %% is exactly why it is worth telling apart from the four that a setting does
    %% raise: a reader reported here is one that has run out of stream.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator([{0, 200, 42}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, stall_opts(#{})),
    Start = range_start(S0, 0),
    {_S1, E1} = deliver(S0, 0, Start, pattern(Start, 100), continue),
    ?assertEqual([reach], stalls(E1)).

stall_peek_failed_reported_when_the_group_fetch_fails(_Config) ->
    %% Also budget left over and nothing to spend it on, but for a transient
    %% reason that resolves itself on the fault clock. Folded into `reach` it
    %% would read as a reader that had run out of stream, and an S3 having
    %% trouble fetching group objects would look like the end of the manifest.
    FragRef = frag_ref(0, 200, 42),
    Iterator = mock_iterator_failing_group([{0, 200, 42}], {100, 500, 43}),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, stall_opts(#{})),
    Start = range_start(S0, 0),
    {_S1, E1} = deliver(S0, 0, Start, pattern(Start, 100), continue),
    ?assertEqual([peek_failed], stalls(E1)).

pool_busy_backoff_capped_at_500(_Config) ->
    %% pool_busy means the pool is growing (a connection's TLS handshake is in
    %% progress), so it uses a mild backoff that doubles from 25ms and caps at
    %% 500ms, not the network-error exponential sequence.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    {S1, [{set_timer, pool_busy, 25}]} = fail_then_retry(S0, 0, pool_busy),
    {S2, [{set_timer, pool_busy, 50}]} = fail_then_retry(S1, 0, pool_busy),
    {S3, [{set_timer, pool_busy, 100}]} = fail_then_retry(S2, 0, pool_busy),
    {S4, [{set_timer, pool_busy, 200}]} = fail_then_retry(S3, 0, pool_busy),
    {S5, [{set_timer, pool_busy, 400}]} = fail_then_retry(S4, 0, pool_busy),
    {S6, [{set_timer, pool_busy, 500}]} = fail_then_retry(S5, 0, pool_busy),
    %% Capped: stays at 500.
    {_S7, [{set_timer, pool_busy, 500}]} = fail_then_retry(S6, 0, pool_busy),
    ok.

pool_busy_delay_resets_on_data(_Config) ->
    %% A successful data arrival resets the pool_busy backoff to its minimum.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% Escalate the pool_busy delay: 25, 50, 100.
    {S1, [{set_timer, pool_busy, 25}]} = fail_then_retry(S0, 0, pool_busy),
    {S2, [{set_timer, pool_busy, 50}]} = fail_then_retry(S1, 0, pool_busy),
    {S3, [{set_timer, pool_busy, 100}]} = fail_then_retry(S2, 0, pool_busy),
    %% Data arrives successfully.
    Data = binary:copy(<<0>>, 1024),
    {S4, _} = deliver(S3, 0, Data, done),
    %% The next pool_busy starts back at 25ms.
    {_S5, [{set_timer, pool_busy, 25}]} = fail(S4, 0, pool_busy),
    ok.

pool_busy_backoff_independent_of_network_errors(_Config) ->
    %% The pool_busy backoff and the network-error backoff track separate
    %% delays. Interleaving them does not advance the other. This is the
    %% behaviour the fix restores: previously pool_busy shared the 1s/2s/4s
    %% network-error clause and burned the read deadline.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% pool_busy uses its own 25ms start.
    {S1, [{set_timer, pool_busy, 25}]} = fail_then_retry(S0, 0, pool_busy),
    %% A network error still starts at the 1000ms minimum, unaffected.
    {S2, [{set_timer, fault, 1000}]} = fail_then_retry(S1, 0, slow_down),
    %% pool_busy continues from 50ms, not reset by the network error.
    {S3, [{set_timer, pool_busy, 50}]} = fail_then_retry(S2, 0, pool_busy),
    %% The network backoff likewise continues from 2000ms.
    {_S4, [{set_timer, fault, 2000}]} = fail_then_retry(S3, 0, slow_down),
    ok.

pool_busy_delay_resets_once_its_range_waits_on_the_other_clock(_Config) ->
    %% A range released by a pool_busy retry stops waiting on the pool_busy
    %% clock the moment it fails again on the network one: it is queued on that
    %% clock now, and `status` says so. Leaving the pool_busy stamp on it kept
    %% the pool_busy clock looking busy for the life of the range, so its delay
    %% was never handed back and the next genuine pool-busy waited as long as
    %% the last round had grown to - against a pool that had recovered in
    %% between.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    {S1, E1} = fail(S0, 0, 8, pool_busy),
    ?assertEqual([{set_timer, pool_busy, 25}], E1),
    %% The retry re-issues that range, and this time it fails on the network.
    {S2, _} = retry(S1, pool_busy),
    {S3, E3} = fail(S2, 0, 8, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], E3),
    %% Any delivery is where idle clocks are handed back. Nothing waits on
    %% pool_busy now, so the next one starts from the minimum again.
    {S4, _} = deliver(S3, 0, 1008, pattern(1008, 1000), done),
    {_S5, E5} = fail(S4, 0, 2008, pool_busy),
    ?assertEqual([{set_timer, pool_busy, 25}], E5).

pool_busy_delay_resets_once_its_range_completes_empty(_Config) ->
    %% The same handover as
    %% `pool_busy_delay_resets_once_its_range_waits_on_the_other_clock`, by the
    %% other door onto the fault clock: the re-issued range is not failed but
    %% answered with nothing, which backs it off just the same. Both doors have
    %% to take the pool_busy stamp off it.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    {S1, E1} = fail(S0, 0, 8, pool_busy),
    ?assertEqual([{set_timer, pool_busy, 25}], E1),
    %% The retry re-issues that range, and this time S3 closes it empty.
    {S2, _} = retry(S1, pool_busy),
    {S3, E3} = deliver(S2, 0, 8, <<>>, done),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E3]),
    %% That delivery is also where idle clocks are handed back.
    {_S4, E4} = fail(S3, 0, 2008, pool_busy),
    ?assertEqual([{set_timer, pool_busy, 25}], E4).

become_local_cancels_the_retry_timers(_Config) ->
    %% Becoming local answers the read and the shell stops the reader, but a
    %% `retry` already in the shell's mailbox is honoured until its timer is
    %% cancelled. It would drive a pass over a state this event has just
    %% emptied - the buffer re-based at the start of the fragment - and
    %% re-request that fragment from its first byte, spending GETs and pooled
    %% connections on bytes the consumer is already reading locally.
    FragRef = frag_ref(0, 1_000_000, 42),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, mock_iterator([{0, 1_000_000, 42}])),
    {S1, E1} = fail(S0, 0, pool_busy),
    ?assertEqual([{set_timer, pool_busy, 25}], E1),
    {_S2, E2} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {iterator_refreshed, end_of_manifest}
    ),
    ?assertEqual(
        [{cancel_requests, all}, {cancel_timers, all}, {reply, {become_local, 0}}], E2
    ),
    %% The same holds when the manifest runs out on a refreshed iterator, which
    %% reaches the local tier through a clause of its own.
    {S3, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, mock_iterator([{0, 1_000_000, 42}])),
    {S4, E4} = fail(S3, 0, pool_busy),
    ?assertEqual([{set_timer, pool_busy, 25}], E4),
    {_S5, E5} = rabbitmq_stream_s3_remote_reader_core:step(
        S4, {iterator_refreshed, mock_iterator([{0, 1_000_000, 42}])}
    ),
    ?assertEqual([{cancel_timers, all}, {reply, {become_local, 0}}], E5).

group_fetch_failure_retries_not_become_local(_Config) ->
    %% Advancing past the current fragment, the next entry is a group object
    %% whose fetch fails transiently. The core must retry (set_timer), not route
    %% the consumer to the local tier: the group is part of the remote tier
    %% being read, so becoming local could serve missing or wrong data (F3,
    %% Tier overlap).
    FragRef = frag_ref(0, 100, 42),
    Iterator = mock_iterator_failing_group([{0, 100, 42}], {100, 0, 99}),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% The frontier looks one fragment ahead as soon as the current one is
    %% spoken for, so the failing group fetch is met on this delivery's pass and
    %% arms the round's timer (see `failed_group_peek_arms_its_own_retry`).
    Data = binary:copy(<<0>>, 100),
    {S1, E1} = deliver(S0, 0, Data, done),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E1]),
    %% Read past the end → fragment transition → group fetch fails. The round's
    %% timer is still pending, so this must not arm a second one; what matters
    %% is that the consumer is not routed to the local tier.
    {_S2, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {read, 164, 50, chunk_boundary}
    ),
    ?assertEqual([], Effects).

group_fetch_failure_on_refreshed_iterator_retries(_Config) ->
    %% After a refresh, advancing the refreshed iterator hits a transient group
    %% fetch error. Retry rather than becoming local. Without the fix the
    %% `{iterator_refreshed, _}` handler collapsed any non-{ok} result to
    %% become_local.
    FragRef = frag_ref(0, 100, 42),
    Iterator = mock_iterator([{0, 100, 42}]),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% A read is pending (the situation in which a refresh is requested).
    {S1, _} = rabbitmq_stream_s3_remote_reader_core:step(S0, {read, 64, 50, chunk_boundary}),
    %% The shell feeds back a refreshed iterator whose group fetch fails.
    Refreshed = mock_iterator_failing_group([{0, 100, 42}], {100, 0, 99}),
    {_S2, Effects} = rabbitmq_stream_s3_remote_reader_core:step(
        S1, {iterator_refreshed, Refreshed}
    ),
    ?assertMatch([{set_timer, _, _}], Effects),
    ?assertEqual([], [E || {reply, {become_local, _}} = E <- Effects]).

group_fetch_failure_on_refreshed_iterator_drops_cancelled_requests(_Config) ->
    %% The shell cancels every in-flight request before feeding back a refreshed
    %% iterator, so a request left in the queue could never be answered: nothing
    %% re-issues it and `flushable/2` reports it blocked, which wedges its
    %% fragment until the read deadline. The group-fetch-failed branch is the one
    %% that keeps its state rather than rebuilding it, so it has to drop them.
    FragRef = frag_ref(0, 100, 42),
    Iterator = mock_iterator([{0, 100, 42}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator),
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 50),
    ?assertMatch([_ | _], outstanding_ranges(S1)),
    Refreshed = mock_iterator_failing_group([{0, 100, 42}], {100, 0, 99}),
    {S2, _} = rabbitmq_stream_s3_remote_reader_core:step(S1, {iterator_refreshed, Refreshed}),
    ?assertEqual([], outstanding_ranges(S2)),
    %% The reader is not wedged: the retry puts the current fragment back on the
    %% wire rather than waiting out the deadline.
    {S3, E} = retry(S2, fault),
    ?assertMatch([_ | _], [Eff || {start_request, _, _, _, _} = Eff <- E]),
    ?assertMatch([_ | _], outstanding_ranges(S3)).

group_fetch_failure_backs_off_and_retries(_Config) ->
    %% A persistently-failing group fetch backs off exponentially and keeps
    %% re-attempting the fetch (the retry re-enters the transition and calls the
    %% iterator again), rather than giving up to local. The read deadline, not a
    %% local fallback, bounds the loop.
    FragRef = frag_ref(0, 100, 42),
    Iterator = mock_iterator_failing_group([{0, 100, 42}], {100, 0, 99}),
    {S0, _} = init(stream_id(), FragRef, 64, Iterator),
    %% First failure: the frontier's look-ahead → retry at the minimum delay.
    Data = binary:copy(<<0>>, 100),
    {S1, E0} = deliver(S0, 0, Data, done),
    [{set_timer, _, D1}] = [E || {set_timer, _, _} = E <- E0],
    %% The transition meets the same failure while that round is still pending,
    %% so it neither re-arms nor becomes local.
    {S2, E1} = rabbitmq_stream_s3_remote_reader_core:step(S1, {read, 164, 50, chunk_boundary}),
    ?assertEqual([], E1),
    %% The retry re-attempts the fetch (still failing) → retry at a larger delay.
    {_S3, E2} = retry(S2, fault),
    [{set_timer, _, D2}] = [E || {set_timer, _, _} = E <- E2],
    ?assert(D2 > D1),
    ?assertEqual([], [E || {reply, {become_local, _}} = E <- E2]).

next_fragment_peek_is_fetched_once(_Config) ->
    %% Looking a fragment ahead descends into a group node, which is a
    %% synchronous S3 GET. Every fragment here is fully spoken for by one range,
    %% so every later pass - one per delivered frame - reaches the look-ahead.
    %% Fetching a group each time would block the reader on S3 for every frame
    %% it receives, with the caller's read deadline running.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_groups(
        [{0, 1000, 42}], [{2000, 1000, 7}, {4000, 1000, 9}], Fetches
    ),
    {S0, _} = init(stream_id(), frag_ref(0, 1000, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 4000
    }),
    %% The first delivery's pass covers the whole current fragment and spills
    %% through both fragments behind it, descending into each one's group once.
    {S1, _} = deliver(S0, 0, 8, pattern(8, 100), continue),
    ?assertEqual(2, counters:get(Fetches, 1)),
    ?assertMatch([{0, _, _}, {2000, _, _}, {4000, _, _}], outstanding_ranges(S1)),
    %% Ten more passes with both fragments fully spoken for and the window still
    %% open: every one of them reaches the peek.
    S2 = lists:foldl(
        fun(_, Acc) ->
            {Acc1, _} = deliver(Acc, 0, 8, pattern(8, 100), continue),
            Acc1
        end,
        S1,
        lists:seq(1, 10)
    ),
    ?assertEqual(2, counters:get(Fetches, 1)),
    %% Moving on consumes only the head of the look-ahead. The entries behind it
    %% were walked from the same iterator and still name the fragments after the
    %% new current one, so the transition costs no descent - the reader keeps
    %% both the reach it had bought and the group fetches it had paid for.
    {S3, _} = deliver(S2, 2000, 8, pattern(8, 1000), done),
    {_S4, E} = read(S3, ?SEGMENT_HEADER_B + 1000, 50),
    ?assertMatch([{next_fragment, 2000}], [R || {reply, R} <- replies(E)]),
    ?assertEqual(2, counters:get(Fetches, 1)).

failed_group_peek_is_retried_on_the_backoff(_Config) ->
    %% A group fetch that fails transiently is not an answer worth remembering,
    %% but it is a reason not to ask again until the retry timer fires: asking
    %% per pass would put a group GET behind every frame the reader receives
    %% while S3 is already having trouble.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_failing_group([{0, 1000, 42}], {2000, 0, 7}, Fetches),
    {S0, _} = init(stream_id(), frag_ref(0, 1000, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 4000
    }),
    {S1, _} = deliver(S0, 0, 8, pattern(8, 100), continue),
    ?assertEqual(1, counters:get(Fetches, 1)),
    S2 = lists:foldl(
        fun(_, Acc) ->
            {Acc1, _} = deliver(Acc, 0, 8, pattern(8, 100), continue),
            Acc1
        end,
        S1,
        lists:seq(1, 5)
    ),
    ?assertEqual(1, counters:get(Fetches, 1)),
    %% A retry round is when it is worth another attempt.
    {_S3, _} = retry(S2, fault),
    ?assertEqual(2, counters:get(Fetches, 1)).

failed_group_peek_is_not_retried_on_the_pool_clock(_Config) ->
    %% A store error says the group object could not be fetched, which the
    %% `pool_busy` clock knows nothing about: it runs 25-500ms and fires for as
    %% long as the pool has no free connection. Clearing the memo on it
    %% re-attempted the fetch up to 40x more often than the fault backoff it is
    %% paced by, and `arm_peek_retry/4` could not slow it down because the fault
    %% timer it arms was already pending. Every attempt is a synchronous group
    %% GET inside the core, so it blocks the reader while the caller's read
    %% deadline burns.
    %%
    %% A descent that failed *because* of the pool is the other way round; see
    %% `pool_failed_group_peek_is_retried_on_the_pool_clock`.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_failing_group([{0, 1000, 42}], {2000, 0, 7}, Fetches),
    {S0, _} = init(stream_id(), frag_ref(0, 1000, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 4000
    }),
    {S1, _} = deliver(S0, 0, 8, pattern(8, 100), continue),
    ?assertEqual(1, counters:get(Fetches, 1)),
    S2 = lists:foldl(
        fun(_, Acc) ->
            {Acc1, _} = retry(Acc, pool_busy),
            Acc1
        end,
        S1,
        lists:seq(1, 5)
    ),
    ?assertEqual(1, counters:get(Fetches, 1)),
    %% The clock the retry is paced by still clears it.
    {_S3, _} = retry(S2, fault),
    ?assertEqual(2, counters:get(Fetches, 1)).

pool_failed_group_peek_is_retried_on_the_pool_clock(_Config) ->
    %% A descent that could not get a connection never asked the store anything,
    %% so there is nothing to back off from: what it is waiting for is a free
    %% connection, which is what the pool clock paces. On the fault clock a
    %% reader at a fragment boundary would sit out a growing backoff, up to 30s,
    %% for a condition that clears in milliseconds.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_failing_group(
        [{0, 1000, 42}], {2000, 0, 7}, Fetches, pool_busy
    ),
    {S0, _} = init(stream_id(), frag_ref(0, 1000, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 4000
    }),
    {S1, E1} = deliver(S0, 0, ?SEGMENT_HEADER_B, pattern(8, 100), continue),
    ?assertEqual(1, counters:get(Fetches, 1)),
    ?assertEqual([{set_timer, pool_busy, 25}], [E || {set_timer, _, _} = E <- E1]),
    %% The fault clock is not what this memo waits on, so its round does not
    %% clear it.
    {S2, _} = retry(S1, fault),
    ?assertEqual(1, counters:get(Fetches, 1)),
    %% The pool clock does, and the re-attempt fails the same way, so the next
    %% round is armed at the grown pool delay rather than a fault one.
    {_S3, E3} = retry(S2, pool_busy),
    ?assertEqual(2, counters:get(Fetches, 1)),
    ?assertEqual([{set_timer, pool_busy, 50}], [E || {set_timer, _, _} = E <- E3]).

pool_exhausted_group_peek_is_retried_on_the_pool_clock(_Config) ->
    %% The two saturation kinds are the same wait for this purpose: neither
    %% reached the store.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_failing_group(
        [{0, 1000, 42}], {2000, 0, 7}, Fetches, pool_exhausted
    ),
    {S0, _} = init(stream_id(), frag_ref(0, 1000, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 4000
    }),
    {_S1, E1} = deliver(S0, 0, ?SEGMENT_HEADER_B, pattern(8, 100), continue),
    ?assertEqual([{set_timer, pool_busy, 25}], [E || {set_timer, _, _} = E <- E1]).

failed_group_peek_arms_its_own_retry(_Config) ->
    %% Nothing else arms a timer on this path: the ranges already queued are
    %% healthy, so no request error runs, and the `failed` memo is only ever
    %% cleared by a retry round. Without a timer of its own the memo would be
    %% permanent for the life of the iterator - the frontier would stop spilling
    %% into the next fragment, the pipeline would drain as the queued ranges
    %% completed, and the window would sit idle for the rest of the current
    %% fragment, the stall ending only when the consumer reached the boundary.
    Fetches = counters:new(1, []),
    Iterator = mock_iterator_counting_failing_group([{0, 1000, 42}], {2000, 0, 7}, Fetches),
    {S0, _} = init(stream_id(), frag_ref(0, 1000, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 4000
    }),
    %% The peek failed during a frontier pass whose queued range - the current
    %% fragment's, issued by the placement pass - is perfectly healthy.
    {S1, E1} = deliver(S0, 0, ?SEGMENT_HEADER_B, pattern(8, 100), continue),
    ?assertEqual(1, counters:get(Fetches, 1)),
    ?assertMatch([{0, ?SEGMENT_HEADER_B, _}], outstanding_ranges(S1)),
    ?assertEqual([{set_timer, fault, 1000}], [E || {set_timer, _, _} = E <- E1]),
    %% One timer for the round, not one per pass: further passes see the memo
    %% and must not re-arm (which would also re-grow the backoff).
    {S2, E2} = deliver(S1, 0, ?SEGMENT_HEADER_B, pattern(8, 100), continue),
    ?assertEqual([], [E || {set_timer, _, _} = E <- E2]),
    %% The retry clears the memo, re-attempts the fetch and, since it fails
    %% again, arms the next round at the grown delay.
    {_S3, E3} = retry(S2, fault),
    ?assertEqual(2, counters:get(Fetches, 1)),
    ?assertEqual([{set_timer, fault, 2000}], [E || {set_timer, _, _} = E <- E3]).

read_larger_than_the_window_is_still_served(_Config) ->
    %% The byte budgets bound prefetch; the read in hand is not optional. A read
    %% of N bytes cannot be served while fewer than N are outstanding, so a
    %% budget below N wedges the reader for good: `room/1` refuses, nothing is
    %% issued, and the deadline is no escape because the retry refetches to the
    %% same budget. Both ceilings are therefore floored at what the pending read
    %% needs. Reads are chunk sized, so one chunk larger than the budget reaches
    %% it.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 1000,
        max_memory => 4_000,
        max_depth => 8,
        inflight_initial => 2
    }),
    %% A read half again the fetch ceiling.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 3000),
    %% Answering everything it asks for must serve the read. Before the fix it
    %% asked for nothing at all from here on, so no number of rounds served it.
    {Served, S} = answer_until_served(S1, 20),
    ?assertEqual(pattern(?SEGMENT_HEADER_B, 3000), Served),
    %% Exceeding the ceiling is confined to the read that needed it. Once served
    %% the floor it put under `fetch_ceiling/1` is gone, so the reader is back to
    %% the two requests its target allows, plus the one range of slack that
    %% admitting on `room/1` always leaves.
    {Committed, _Buffered, _} = load(S),
    ?assert(Committed =< 3 * 1000),
    %% And it is still fetching: serving an oversized read leaves the reader
    %% running against its target rather than wedged at a ceiling it can no
    %% longer grow past, which is the failure this whole case is named for.
    ?assertMatch([_ | _], outstanding_ranges(S)).

%% Answer every outstanding range in full, round after round, until the pending
%% read is replied to. Returns the served bytes.
answer_until_served(_State, 0) ->
    error(never_served);
answer_until_served(State0, Rounds) ->
    case outstanding_ranges(State0) of
        [] ->
            error({nothing_outstanding_and_no_reply, Rounds});
        Ranges ->
            {State, Effects} = lists:foldl(
                fun({Fragment, Start, End}, {Acc, EffAcc}) ->
                    {Acc1, Eff} = deliver(
                        Acc, Fragment, Start, pattern(Start, End - Start + 1), done
                    ),
                    {Acc1, EffAcc ++ Eff}
                end,
                {State0, []},
                Ranges
            ),
            case [D || {reply, {ok, D}} <- replies(Effects)] of
                [Served] -> {Served, State};
                [] -> answer_until_served(State, Rounds - 1)
            end
    end.

group_fetch_failure_keeps_the_ranges_in_flight(_Config) ->
    %% The failure is in advancing the iterator, which says nothing about the
    %% fragment GETs already on the wire: they may still be delivering the bytes
    %% the pending read is waiting for. Dropping them also closes their pooled
    %% connections (`cancel_async/2` must, to stop the response draining), so a
    %% failed group fetch used to tear down a full depth of healthy connections
    %% out of a pool shared with the manifest, group and index GETs.
    Iterator = mock_iterator_failing_group([{0, 100, 42}], {100, 0, 99}),
    {S0, _} = init(stream_id(), frag_ref(0, 100, 42), ?SEGMENT_HEADER_B, Iterator, #{
        request_size => 50
    }),
    %% The fragment is two requests wide and the target is the fixture's depth,
    %% so the read puts the second half on the wire as well.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 50),
    ?assertEqual([{0, 8, 57}, {0, 58, 107}], outstanding_ranges(S1)),
    %% Answer the first range only, then read past the fragment's end. That is
    %% the transition, and its look-ahead is the failing group fetch - with the
    %% second range still streaming.
    {S2, _} = deliver(S1, 0, 8, pattern(8, 50), done),
    Before = outstanding_ranges(S2),
    ?assertEqual([{0, 58, 107}], Before),
    {S3, E3} = read(S2, ?SEGMENT_HEADER_B + 100, 50),
    ?assertEqual([], [E || {cancel_requests, _} = E <- E3]),
    ?assertEqual([], [E || {cancel_request, _} = E <- E3]),
    ?assertEqual([], [E || {reply, {become_local, _}} = E <- E3]),
    %% The range is still outstanding and was not re-issued: it never stopped
    %% streaming, and its pooled connection was not closed under it.
    ?assertEqual(Before, outstanding_ranges(S3)),
    ?assertEqual([], [E || {start_request, _, _, _, _} = E <- E3]).

pool_busy_retry_does_not_release_a_throttled_range(_Config) ->
    %% Each backoff kind arms its own timer. A pool_busy failure must not stand
    %% in for an S3 fault: with one shared timer the fault's 1s backoff was
    %% neither armed nor grown, and the pool's 25ms timer put the range S3 had
    %% just throttled straight back on the wire.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    [{0, A, _}, {0, B, _} | _] = outstanding_ranges(S0),
    {S1, E1} = fail(S0, 0, A, pool_busy),
    ?assertEqual([{set_timer, pool_busy, 25}], E1),
    %% The S3 fault arms its own timer at its own minimum.
    {S2, E2} = fail(S1, 0, B, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], E2),
    %% The pool's timer releases only the range that waited on the pool.
    {S3, E3} = retry(S2, pool_busy),
    ?assertEqual(
        [{key(), {A, A + 999}, 0}],
        starts(E3)
    ),
    %% The throttled range goes back only on its own timer, and the fault
    %% backoff has grown in the meantime rather than being lost.
    {S4, E4} = retry(S3, fault),
    ?assertEqual(
        [{key(), {B, B + 999}, 0}],
        starts(E4)
    ),
    {_S5, E5} = fail(S4, 0, B, slow_down),
    ?assertEqual([{set_timer, fault, 2000}], E5).

partial_throttling_does_not_reset_the_backoff(_Config) ->
    %% S3 answering some ranges while throttling others is what throttling looks
    %% like to a pipelined reader. A delivery must not hand back the delay the
    %% throttled ranges just earned, or the reader retries a throttling S3 at
    %% the minimum delay for as long as anything at all is getting through.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    [{0, A, _}, {0, B, _} | _] = outstanding_ranges(S0),
    {S1, E1} = fail(S0, 0, A, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], E1),
    %% A sibling range delivers while A is still queued for retry.
    {S2, _} = deliver(S1, 0, B, pattern(B, 1000), done),
    %% A's retry fires and it fails again: the backoff continues from 2s.
    {S3, _} = retry(S2, fault),
    {_S4, E2} = fail(S3, 0, A, slow_down),
    ?assertEqual([{set_timer, fault, 2000}], E2).

retry_round_in_flight_does_not_reset_the_backoff(_Config) ->
    %% The moment a retry timer fires, no timer is armed and nothing is left in
    %% backoff - but the round it released has proven nothing yet. A sibling
    %% delivering in that window must not hand the clock back to its minimum:
    %% under a throttling S3, some ranges of every round are answered and the
    %% rest are not, so the delay would oscillate between its first two steps
    %% for as long as the throttling lasted.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    [{0, A, _}, {0, B, _} | _] = outstanding_ranges(S0),
    {S1, [{set_timer, fault, 1000}]} = fail(S0, 0, A, slow_down),
    {S2, _} = retry(S1, fault),
    %% A is back on the wire; B answers while it is still outstanding.
    {S3, _} = deliver(S2, 0, B, pattern(B, 1000), done),
    %% A is throttled again: the backoff continues from 2s.
    {_S4, E} = fail(S3, 0, A, slow_down),
    ?assertEqual([{set_timer, fault, 2000}], E).

contention_backoff_is_not_undone_by_its_own_retry(_Config) ->
    %% Giving back a quarter of the target has to survive the retry that
    %% follows it. The ranges the back-off put back are re-issued by
    %% `issue_ready/1`, and gating that on the depth cap alone put every one of
    %% them on the wire again at the concurrency S3 had just asked the reader to
    %% come down from - so a throttled reader answered the throttling by
    %% repeating it.
    S0 = climbing(tuner_state(#{max_depth => 32})),
    ?assertEqual(8, inflight_target(S0)),
    %% A read fills the wire to the target.
    {S1, _} = read(S0, ?SEGMENT_HEADER_B, 100),
    Outstanding = outstanding_ranges(S1),
    ?assertEqual(8, length(Outstanding)),
    %% S3 throttles the whole round.
    S2 = lists:foldl(
        fun({0, Start, _}, Acc) ->
            {Acc1, _} = fail(Acc, 0, Start, slow_down),
            Acc1
        end,
        S1,
        Outstanding
    ),
    {S3, _} = tick(S2, 100_000),
    ?assertEqual(6, inflight_target(S3)),
    %% The retry releases all eight, and the new target is what bounds how many
    %% of them go back out. The other two keep their place in the queue and
    %% follow as the ones ahead of them answer.
    {S4, Effects} = retry(S3, fault),
    ?assertEqual(6, length(starts(Effects))),
    ?assertEqual(8, length(outstanding_ranges(S4))).

backoff_resets_once_the_retried_range_delivers(_Config) ->
    %% The other side of the same rule: once the round has come back, the clock
    %% is reset by that very delivery, so a reader that has recovered does not
    %% carry a grown delay into its next unrelated failure.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    [{0, A, _}, {0, B, _} | _] = outstanding_ranges(S0),
    {S1, [{set_timer, fault, 1000}]} = fail(S0, 0, A, slow_down),
    {S2, _} = retry(S1, fault),
    {S3, _} = deliver(S2, 0, A, pattern(A, 1000), done),
    {_S4, E} = fail(S3, 0, B, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], E).

backoff_resets_when_the_retried_range_delivers_but_stays_queued(_Config) ->
    %% Delivering is what answers a retry round, not leaving the queue. A range
    %% that has delivered every byte can sit in the queue for a while yet -
    %% blocked behind an unfinished predecessor, as here - and while it does,
    %% counting it as still owing the clock an answer holds the delay wherever
    %% the burst grew it. A throttling burst that recovers would then pace the
    %% next unrelated failure from seconds rather than from the minimum.
    {S0, _} = pipelined_state(#{max_memory => 8_000, max_depth => 32}),
    [{0, A, _}, {0, B, _} | _] = outstanding_ranges(S0),
    {S1, [{set_timer, fault, 1000}]} = fail(S0, 0, B, slow_down),
    {S2, _} = retry(S1, fault),
    %% B answers in full, but A is still owed, so B cannot flush and keeps its
    %% place in the queue.
    {S3, _} = deliver(S2, 0, B, pattern(B, 1000), done),
    ?assert(lists:member({B, B + 999}, fragment_ranges(S3, 0))),
    %% The round has come back all the same: the next failure starts over.
    {_S4, E} = fail(S3, 0, A, slow_down),
    ?assertEqual([{set_timer, fault, 1000}], E).

degenerate_prefetch_settings_are_clamped(_Config) ->
    %% `prefetch_request_size` and `prefetch_max_depth` are plain app-env
    %% settings with no schema to reject a zero, and either one of them stops
    %% the reader dead: a zero depth has `room/1` refuse however far
    %% behind the consumer falls, and a zero request size asks S3 for an
    %% inverted range that it rejects and that counts nothing against the
    %% window, so the depth fills with them. Both are floored, as the window
    %% ceiling already is, so a misconfigured reader still makes progress.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    Opts = #{request_size => 0, max_memory => 0, max_depth => 0},
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator, Opts),
    ?assertEqual([{8, 8}], fragment_ranges(S0, 0)),
    %% And it serves what it fetched rather than stalling on it.
    {S1, _} = deliver(S0, 0, 8, pattern(8, 1), done),
    {_S2, E2} = read(S1, ?SEGMENT_HEADER_B, 1),
    ?assertMatch([{reply, {ok, _}} | _], E2).

end_of_manifest_transition_drops_outstanding_requests(_Config) ->
    %% The transition has nowhere to go, so it stays on the current fragment and
    %% resets its buffer. Any range still reading that fragment could never
    %% flush into the reset buffer again - it would wedge the reassembly queue
    %% and hold its pooled connection - so the requests go with the buffer.
    FragRef = frag_ref(0, 1_000_000, 42),
    Iterator = mock_iterator([{0, 1_000_000, 42}]),
    {S0, _} = init(stream_id(), FragRef, ?SEGMENT_HEADER_B, Iterator),
    ?assertMatch([_ | _], outstanding_ranges(S0)),
    {S1, E} = rabbitmq_stream_s3_remote_reader_core:step(
        S0, {iterator_refreshed, end_of_manifest}
    ),
    ?assertEqual([{cancel_requests, all}, {cancel_timers, all}, {reply, {become_local, 0}}], E),
    ?assertEqual([], outstanding_ranges(S1)).
