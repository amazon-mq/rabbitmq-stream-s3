%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(timeline_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("proper/include/proper.hrl").
-include_lib("stdlib/include/assert.hrl").
-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3_manifest, [manifest]).

all() ->
    [
        match_when_leader_holds_last_chunk,
        match_when_manifest_is_a_prefix_of_the_leader_epoch,
        reset_when_leader_log_starts_after_the_manifest,
        match_when_leader_log_starts_at_next_offset,
        truncate_to_the_last_common_chunk,
        truncate_within_the_manifest_epoch,
        reset_when_the_common_chunk_is_below_first_offset,
        reset_when_no_epoch_matches,
        reset_when_the_leader_log_is_empty,
        empty_manifest_matches_on_a_leader_boundary,
        empty_manifest_resets_elsewhere,
        empty_manifest_with_history_follows_it,
        chunk_on_timeline,
        agrees_with_osiris_truncate_to
    ].

init_per_suite(Config) ->
    %% One chunk per segment, so deleting the segments below a chunk leaves a
    %% log that starts at that chunk.
    ok = application:set_env(osiris, max_segment_size_chunks, 1),
    Config.

end_per_suite(Config) ->
    ok = application:unset_env(osiris, max_segment_size_chunks),
    Config.

%% The property takes under a minute, so a run far longer than that is stuck.
suite() ->
    [{timetrap, {minutes, 10}}].

init_per_testcase(TestCase, Config) ->
    Dir = filename:join(?config(priv_dir, Config), TestCase),
    ok = filelib:ensure_path(Dir),
    [{dir, Dir}, {watchdog_pid, start_watchdog(self())} | Config].

end_per_testcase(_TestCase, Config) ->
    exit(?config(watchdog_pid, Config), kill),
    Config.

%% Logs where the test case process is every minute after the first two, so a
%% stuck run shows what it is blocked on.
start_watchdog(Pid) ->
    spawn(fun() -> watchdog(Pid, 120_000) end).

watchdog(Pid, Delay) ->
    receive
    after Delay ->
        case erlang:process_info(Pid, [current_stacktrace, message_queue_len, messages]) of
            undefined ->
                ok;
            [Stack, QueueLen, {messages, Messages}] ->
                ct:pal(
                    "Test case process ~w still running:~n~p~n~p~nFirst messages: ~p",
                    [Pid, Stack, QueueLen, lists:sublist(Messages, 5)]
                )
        end,
        watchdog(Pid, 60_000)
    end.

%% ------------------------------------------------------------------
%% Examples
%% ------------------------------------------------------------------

%% The manifest holds [10, 30) in epochs 1 and 2. The leader is on the same
%% timeline.
manifest() ->
    #manifest{first_offset = 10, next_offset = 30, epochs = [{1, 15}, {2, 29}]}.

match_when_leader_holds_last_chunk(_Config) ->
    ?assertEqual(match, reconcile(manifest(), {0, 29}, [{1, 15}, {2, 29}])).

%% The leader has written more of epoch 2, and then epoch 3.
match_when_manifest_is_a_prefix_of_the_leader_epoch(_Config) ->
    ?assertEqual(match, reconcile(manifest(), {20, 49}, [{2, 35}, {3, 49}])).

%% The gap rule: the leader's log no longer holds the manifest's last chunk.
reset_when_leader_log_starts_after_the_manifest(_Config) ->
    ?assertEqual(reset, reconcile(manifest(), {31, 49}, [{2, 35}, {3, 49}])).

%% The leader no longer holds chunk 29, but its log starts at 30 in epoch 2,
%% the epoch of chunk 29, or a later one, so it continues the manifest.
match_when_leader_log_starts_at_next_offset(_Config) ->
    ?assertEqual(match, reconcile(manifest(), {30, 49}, [{2, 35}, {3, 49}])),
    ?assertEqual(match, reconcile(manifest(), {30, 49}, [{3, 49}])),
    %% A log that starts in an older epoch is on another timeline.
    ?assertEqual(reset, reconcile(manifest(), {30, 49}, [{1, 49}])).

%% Epoch 2 on the old leader wrote chunks [16, 30). The new leader only has
%% epoch 1 up to 15, then its own epoch 3.
truncate_to_the_last_common_chunk(_Config) ->
    ?assertEqual({truncate, 15}, reconcile(manifest(), {0, 40}, [{1, 15}, {3, 40}])).

%% The leader's epoch 2 ends at 20, inside the manifest's epoch 2.
truncate_within_the_manifest_epoch(_Config) ->
    ?assertEqual({truncate, 20}, reconcile(manifest(), {0, 40}, [{1, 15}, {2, 20}, {4, 40}])).

%% The leader's last epoch-1 chunk is below the manifest's first offset, so the
%% common chunk is not in the manifest.
reset_when_the_common_chunk_is_below_first_offset(_Config) ->
    M = #manifest{first_offset = 10, next_offset = 30, epochs = [{1, 29}]},
    ?assertEqual(reset, reconcile(M, {0, 40}, [{1, 5}, {3, 40}])).

reset_when_no_epoch_matches(_Config) ->
    ?assertEqual(reset, reconcile(manifest(), {0, 40}, [{3, 40}])).

reset_when_the_leader_log_is_empty(_Config) ->
    ?assertEqual(reset, reconcile(manifest(), empty, [])).

empty_manifest_matches_on_a_leader_boundary(_Config) ->
    %% A new stream.
    ?assertEqual(match, reconcile(#manifest{}, empty, [])),
    M = #manifest{first_offset = 30, next_offset = 30},
    %% The leader's first and next offsets.
    ?assertEqual(match, reconcile(M, {30, 49}, [{3, 49}])),
    ?assertEqual(match, reconcile(M, {10, 29}, [{2, 29}])).

%% Another next offset may not be a chunk boundary on the leader's timeline.
empty_manifest_resets_elsewhere(_Config) ->
    M = #manifest{first_offset = 30, next_offset = 30},
    ?assertEqual(reset, reconcile(M, {10, 49}, [{3, 49}])),
    ?assertEqual(reset, reconcile(M, {40, 49}, [{3, 49}])),
    ?assertEqual(reset, reconcile(M, {10, 20}, [{3, 20}])),
    ?assertEqual(reset, reconcile(M, empty, [])).

%% Retention emptied the manifest at 30, keeping the history of its chunks.
empty_manifest_with_history_follows_it(_Config) ->
    M = #manifest{first_offset = 30, next_offset = 30, epochs = [{1, 15}, {2, 29}]},
    %% The leader holds chunk 29 in epoch 2.
    ?assertEqual(match, reconcile(M, {20, 49}, [{2, 35}, {3, 49}])),
    ?assertEqual(match, reconcile(M, {10, 29}, [{2, 29}])),
    %% The leader's chunk 29 is in another epoch.
    ?assertEqual(reset, reconcile(M, {20, 49}, [{1, 25}, {3, 49}])),
    %% The leader's epochs in any order.
    ?assertEqual(match, reconcile(M, {20, 49}, [{3, 49}, {2, 35}])),
    %% The leader's log starts at chunk 29, which local retention keeps.
    ?assertEqual(match, reconcile(M, {29, 49}, [{2, 35}, {3, 49}])),
    ?assertEqual(reset, reconcile(M, {29, 49}, [{1, 29}, {3, 49}])),
    %% The leader no longer holds chunk 29: the position rule applies.
    ?assertEqual(match, reconcile(M, {30, 49}, [{2, 35}, {3, 49}])),
    %% Unless its log starts in an older epoch.
    ?assertEqual(reset, reconcile(M, {30, 49}, [{1, 35}, {3, 49}])).

chunk_on_timeline(_Config) ->
    Epochs = [{1, 15}, {2, 29}],
    On = fun(Chunk) -> rabbitmq_stream_s3_timeline:on_timeline(Chunk, Epochs) end,
    ?assert(On({1, 15})),
    ?assert(On({2, 16})),
    ?assert(On({2, 29})),
    %% The first epoch has no lower bound: retention removed the chunks below.
    ?assert(On({1, 0})),
    %% Past the epoch's last chunk, or in the range of another epoch.
    ?assertNot(On({1, 16})),
    ?assertNot(On({2, 15})),
    ?assertNot(On({2, 30})),
    %% An epoch the history does not have.
    ?assertNot(On({3, 20})),
    ?assertNot(rabbitmq_stream_s3_timeline:on_timeline({1, 0}, [])).

%% ------------------------------------------------------------------
%% Agreement with osiris_log:truncate_to/4
%% ------------------------------------------------------------------

%% Two timelines share a prefix and then diverge. The manifest holds a range of
%% one and the leader's log a range of the other. The manifest's chunks are
%% written to a real log, and `osiris_log:init_acceptor/3` truncates it against
%% the leader's range and epochs. The decision must keep exactly the chunks the
%% truncation keeps, and only chunks on the leader's timeline.
agrees_with_osiris_truncate_to(Config) ->
    Dir = ?config(dir, Config),
    rabbit_ct_proper_helpers:run_proper(fun() -> prop_agrees_with_osiris(Dir) end, [], 300).

prop_agrees_with_osiris(Dir) ->
    ?FORALL(
        {Manifest, Leader},
        gen_case(),
        begin
            {MFirst, MNext, MChunks} = Manifest,
            {LFirst, LChunks} = Leader,
            CaseDir = filename:join(Dir, integer_to_list(erlang:unique_integer([positive]))),
            {LeaderRange, LeaderEpochs} = write_log(
                filename:join(CaseDir, "leader"), LChunks, LFirst, length(LChunks)
            ),
            MDir = filename:join(CaseDir, "manifest"),
            _ = write_log(MDir, MChunks, MFirst, MNext),
            Decision = reconcile(
                manifest(MFirst, MNext, MChunks), LeaderRange, LeaderEpochs
            ),
            Log = osiris_log:init_acceptor(
                LeaderRange, LeaderEpochs, log_config(MDir, 1_000_000)
            ),
            ok = osiris_log:close(Log),
            {Kept, _} = osiris_log:overview(MDir),
            ok = file:del_dir_r(CaseDir),
            Expected = kept_range(Decision, MFirst, MNext, MChunks),
            Contiguous = contiguous(MFirst, MNext, MChunks, LeaderRange, LeaderEpochs),
            Kind =
                case Decision of
                    {truncate, _} -> truncate;
                    _ when MFirst =:= MNext -> {empty_manifest, Decision};
                    _ when Contiguous =/= false -> {Contiguous, Decision};
                    _ -> Decision
                end,
            collect(
                Kind,
                ?WHENFAIL(
                    ct:pal(
                        "Manifest ~w~nLeader ~w~nLeader range ~w epochs ~w~n"
                        "Decision ~w, kept by osiris ~w, expected ~w",
                        [Manifest, Leader, LeaderRange, LeaderEpochs, Decision, Kept, Expected]
                    ),
                    %% Where the manifest ends right before the leader's log,
                    %% Osiris resets and the decision matches. In the same
                    %% epoch the leader's timeline is the oracle. In a later
                    %% one nothing left shows the manifest's timeline: the
                    %% generator's forks lose committed data, which is when it
                    %% can be off the timeline.
                    case Contiguous of
                        same_epoch ->
                            Decision =:= match andalso
                                on_timeline(Decision, MFirst, MNext, MChunks, LChunks);
                        later_epoch ->
                            Decision =:= match;
                        false ->
                            Kept =:= Expected andalso
                                on_timeline(Decision, MFirst, MNext, MChunks, LChunks)
                    end
                )
            )
        end
    ).

%% A timeline is a list of `{ChunkId, Epoch, NumRecords}`, built from runs of
%% chunks in one epoch, `{Epoch, [NumRecords]}`.
%%
%% The prefix's epochs are increasing from 1 to P. After the fork, at most one
%% side continues epoch P, and the sides' new epochs are disjoint (one side's
%% are P + 1, P + 3, ..., the other's P + 2, P + 4, ...), so each epoch has a
%% single writer.
gen_case() ->
    ?LET(
        {PrefixSteps, Continue, ASteps, BSteps},
        {gen_runs(0, 5), oneof([none, manifest, leader]), gen_runs(0, 3), gen_runs(0, 3)},
        begin
            Prefix = prefix_epochs(PrefixSteps),
            P = lists:foldl(fun({E, _}, _) -> E end, 0, Prefix),
            PrefixChunks = chunks(Prefix, 0),
            Fork = next_offset(PrefixChunks),
            MTimeline =
                PrefixChunks ++ chunks(suffix_epochs(ASteps, P, 1, Continue =:= manifest), Fork),
            LTimeline =
                PrefixChunks ++ chunks(suffix_epochs(BSteps, P, 2, Continue =:= leader), Fork),
            ?LET(
                {{MF, MN}, LF},
                {gen_range(length(MTimeline)), gen_floor(length(LTimeline))},
                {{MF, MN, MTimeline}, {LF, LTimeline}}
            )
        end
    ).

%% Runs as `{EpochStep, [NumRecords]}`.
gen_runs(Min, Max) ->
    ?LET(N, integer(Min, Max), vector(N, {integer(1, 2), non_empty(list(integer(1, 3)))})).

%% Index range [F, N) of the timeline's chunks that the manifest holds.
gen_range(Len) ->
    ?LET(F, integer(0, Len), ?LET(N, integer(F, Len), {F, N})).

%% Index of the leader's first chunk. An empty timeline is an empty log.
gen_floor(0) -> 0;
gen_floor(Len) -> integer(0, Len - 1).

prefix_epochs(Steps) ->
    {Runs, _} = lists:mapfoldl(
        fun({Step, Nums}, Prev) -> {{Prev + Step, Nums}, Prev + Step} end, 0, Steps
    ),
    Runs.

%% A side's runs after the fork. The first run continues epoch P when the side
%% continues the prefix's epoch.
suffix_epochs([{_, Nums} | Rest], P, Class, true) when P > 0 ->
    [{P, Nums} | suffix_epochs(Rest, P, Class, false)];
suffix_epochs(Steps, P, Class, _Continue) ->
    {Runs, _} = lists:mapfoldl(
        fun({Step, Nums}, Prev) -> {{Prev + 2 * Step, Nums}, Prev + 2 * Step} end,
        P + Class - 2,
        Steps
    ),
    Runs.

chunks(Runs, Offset) ->
    {Chunks, _} = lists:foldl(
        fun({Epoch, Nums}, {Acc, O0}) ->
            {Cs, O1} = lists:mapfoldl(fun(Num, O) -> {{O, Epoch, Num}, O + Num} end, O0, Nums),
            {Acc ++ Cs, O1}
        end,
        {[], Offset},
        Runs
    ),
    Chunks.

next_offset([]) ->
    0;
next_offset(Chunks) ->
    {O, _, Num} = lists:last(Chunks),
    O + Num.

%% Write the timeline's chunks with index in [First, Next) to a log, one chunk
%% per segment, then delete the segments below First as retention would.
%% Returns the log's range and epoch history as the leader would report them.
write_log(Dir, Timeline, First, Next) ->
    ok = filelib:ensure_path(Dir),
    Written = lists:sublist(Timeline, Next),
    Log = lists:foldl(
        fun({_O, Epoch, Num}, Log0) ->
            Log1 =
                case Log0 of
                    undefined ->
                        osiris_log:init(log_config(Dir, Epoch));
                    _ ->
                        case osiris_log:get_current_epoch(Log0) of
                            Epoch ->
                                Log0;
                            _ ->
                                ok = osiris_log:close(Log0),
                                osiris_log:init(log_config(Dir, Epoch))
                        end
                end,
            osiris_log:write([<<"r">> || _ <- lists:seq(1, Num)], Log1)
        end,
        undefined,
        Written
    ),
    _ = Log =/= undefined andalso osiris_log:close(Log),
    [delete_segment(Dir, O) || {O, _, _} <- lists:sublist(Written, First)],
    osiris_log:overview(Dir).

delete_segment(Dir, Offset) ->
    Base = filename:join(Dir, io_lib:format("~20..0B", [Offset])),
    ok = file:delete(Base ++ ".index"),
    ok = file:delete(Base ++ ".segment").

%% Segments roll by chunk count, which the suite sets to one. A byte limit
%% below the segment header would roll forever on Osiris versions that roll a
%% segment holding no chunks.
log_config(Dir, Epoch) ->
    #{
        dir => Dir,
        name => Dir,
        epoch => Epoch,
        shared => osiris_log_shared:new(),
        max_segment_size_bytes => 1_000_000_000,
        readers_counter_fun => fun(_) -> ok end,
        %% Without the plugin's hooks, which a suite run earlier in the same
        %% node may have installed: these logs are not stream members.
        log_hooks => undefined,
        options => #{}
    }.

%% The manifest of the timeline's chunks with index in [First, Next).
manifest(First, Next, Timeline) ->
    case lists:sublist(Timeline, First + 1, Next - First) of
        [] ->
            O = offset_at(Timeline, First),
            #manifest{first_offset = O, next_offset = O};
        [{F, _, _} | _] = Held ->
            {L, _, LNum} = lists:last(Held),
            #manifest{first_offset = F, next_offset = L + LNum, epochs = last_epoch_chunk_ids(Held)}
    end.

offset_at(Timeline, Index) when Index < length(Timeline) ->
    element(1, lists:nth(Index + 1, Timeline));
offset_at(Timeline, _Index) ->
    next_offset(Timeline).

last_epoch_chunk_ids(Chunks) ->
    lists:reverse(
        lists:foldl(
            fun
                ({O, E, _}, [{E, _} | Acc]) -> [{E, O} | Acc];
                ({O, E, _}, Acc) -> [{E, O} | Acc]
            end,
            [],
            Chunks
        )
    ).

%% Whether the manifest's chunks end right before the leader's log, with the
%% leader's first chunk in the epoch of the manifest's last chunk or a later one.
contiguous(First, Next, _Timeline, _LeaderRange, _LeaderEpochs) when First =:= Next ->
    false;
contiguous(First, Next, Timeline, LeaderRange, LeaderEpochs) ->
    #manifest{next_offset = N, epochs = Epochs} = manifest(First, Next, Timeline),
    {LastE, _} = lists:last(Epochs),
    case {LeaderRange, lists:sort(LeaderEpochs)} of
        {{N, _}, [{LastE, _} | _]} -> same_epoch;
        {{N, _}, [{E, _} | _]} when E > LastE -> later_epoch;
        _ -> false
    end.

%% The range of offsets a decision keeps, in the form of
%% `osiris_log:overview/1`.
kept_range(reset, _First, _Next, _Timeline) ->
    empty;
kept_range(_Decision, First, First, _Timeline) ->
    empty;
kept_range(match, First, Next, Timeline) ->
    {F, _, _} = lists:nth(First + 1, Timeline),
    {L, _, LNum} = lists:nth(Next, Timeline),
    {F, L + LNum - 1};
kept_range({truncate, ChId}, First, _Next, Timeline) ->
    {F, _, _} = lists:nth(First + 1, Timeline),
    {ChId, _, Num} = lists:keyfind(ChId, 1, Timeline),
    {F, ChId + Num - 1}.

%% Every chunk a decision keeps is on the leader's timeline.
on_timeline(reset, _First, _Next, _MTimeline, _LTimeline) ->
    true;
on_timeline(Decision, First, Next, MTimeline, LTimeline) ->
    Held = lists:sublist(MTimeline, First + 1, Next - First),
    Kept =
        case Decision of
            match -> Held;
            {truncate, ChId} -> [C || {O, _, _} = C <- Held, O =< ChId]
        end,
    lists:all(fun(C) -> lists:member(C, LTimeline) end, Kept).

reconcile(Manifest, LeaderRange, LeaderEpochs) ->
    rabbitmq_stream_s3_timeline:reconcile(Manifest, LeaderRange, LeaderEpochs).
