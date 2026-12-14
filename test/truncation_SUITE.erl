%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(truncation_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("proper/include/proper.hrl").
-include_lib("stdlib/include/assert.hrl").
-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3, [fragment_ref, group_ref]).
-import_record(rabbitmq_stream_s3_manifest, [entry, manifest]).

all() ->
    [
        cut_inside_a_root_fragment,
        cut_on_a_fragment_boundary,
        cut_inside_a_grouped_fragment,
        cut_on_a_group_boundary,
        failed_write_returns_error,
        failed_group_write_returns_the_written_prefix,
        malformed_index_returns_error,
        truncation_keeps_exactly_the_prefix
    ].

%% ------------------------------------------------------------------
%% Examples
%% ------------------------------------------------------------------

%% Three fragments of three one-record chunks each: [0, 3), [3, 6), [6, 9).
cut_inside_a_root_fragment(_Config) ->
    {Manifest, Store} = build(spec([3, 3, 3], none), 0),
    {ok, #{manifest := M, deletions := Dels, created := Created}, Store1} =
        run(Manifest, 4, Store),
    ?assertEqual(5, M#manifest.next_offset),
    ?assertEqual([{1, 4}], M#manifest.epochs),
    ?assertEqual([0, 1, 2, 3, 4], chunk_ids(M, Store1)),
    ?assertMatch([#fragment_ref{offset = 3}], Created),
    ?assertEqual([3, 6], lists:sort([O || #fragment_ref{offset = O} <- Dels])).

cut_on_a_fragment_boundary(_Config) ->
    {Manifest, Store} = build(spec([3, 3, 3], none), 0),
    {ok, #{manifest := M, deletions := Dels, created := Created}, Store1} =
        run(Manifest, 5, Store),
    ?assertEqual(6, M#manifest.next_offset),
    ?assertEqual([0, 1, 2, 3, 4, 5], chunk_ids(M, Store1)),
    ?assertEqual([], Created),
    ?assertMatch([#fragment_ref{offset = 6}], Dels).

%% Fragments [0, 3) and [3, 6) are in a group, and [6, 9) is in the root.
cut_inside_a_grouped_fragment(_Config) ->
    {Manifest, Store} = build(spec([3, 3, 3], 2), 0),
    {ok, #{manifest := M, deletions := Dels, created := Created}, Store1} =
        run(Manifest, 4, Store),
    ?assertEqual([0, 1, 2, 3, 4], chunk_ids(M, Store1)),
    ?assertMatch([#group_ref{offset = 0}, #fragment_ref{offset = 3}], Created),
    ?assertMatch(
        [#fragment_ref{offset = 3}, #fragment_ref{offset = 6}, #group_ref{offset = 0}],
        lists:sort(Dels)
    ).

cut_on_a_group_boundary(_Config) ->
    {Manifest, Store} = build(spec([3, 3, 3], 2), 0),
    {ok, #{manifest := M, deletions := Dels, created := Created}, Store1} =
        run(Manifest, 5, Store),
    ?assertEqual([0, 1, 2, 3, 4, 5], chunk_ids(M, Store1)),
    ?assertEqual([], Created),
    ?assertMatch([#fragment_ref{offset = 6}], Dels),
    ?assertEqual(
        [rabbitmq_stream_s3_manifest:first_entry(Manifest#manifest.entries)],
        rabbitmq_stream_s3_manifest:entry_list(M#manifest.entries)
    ).

failed_write_returns_error(_Config) ->
    {Manifest, Store} = build(spec([3, 3, 3], none), 0),
    Io = (io(Store))#{write_prefix := fun(_, _, _) -> {error, timeout} end},
    ?assertEqual(
        {error, {write_prefix, timeout}, []},
        rabbitmq_stream_s3_truncation:truncate(Manifest, 4, Io)
    ).

%% The prefix of fragment [3, 6) is written, and then its group's write fails:
%% the failure lists the prefix, which no manifest references.
failed_group_write_returns_the_written_prefix(_Config) ->
    {Manifest, Store} = build(spec([3, 3, 3], 2), 0),
    Uid = rabbitmq_stream_s3:uid(),
    Io = (io(Store))#{
        write_prefix := fun(_, _, _) -> {ok, Uid} end,
        write_group := fun(_, _) -> {error, timeout} end
    },
    ?assertMatch(
        {error, {write_group, timeout}, [#fragment_ref{offset = 3, uid = Uid}]},
        rabbitmq_stream_s3_truncation:truncate(Manifest, 4, Io)
    ).

malformed_index_returns_error(_Config) ->
    {Manifest, Store} = build(spec([3, 3, 3], none), 0),
    Io = (io(Store))#{read_index := fun(_) -> {ok, <<0:64, 0:64, 0:32, 1, 2, 3>>} end},
    ?assertMatch(
        {error, {malformed_index, 4, _}, []},
        rabbitmq_stream_s3_truncation:truncate(Manifest, 4, Io)
    ).

%% ------------------------------------------------------------------
%% Property
%% ------------------------------------------------------------------

%% For any manifest tree and any cut, the new manifest holds exactly the
%% original chunks up to the cut, byte for byte, its accounting matches its
%% fragments, every entry's timestamps are those of what it holds, and the
%% objects deleted are exactly the old objects at or above
%% the first offset that the new manifest no longer references.
truncation_keeps_exactly_the_prefix(_Config) ->
    rabbit_ct_proper_helpers:run_proper(fun prop_keeps_exactly_the_prefix/0, [], 500).

prop_keeps_exactly_the_prefix() ->
    ?FORALL(
        {Spec, FirstFragment, CutSeed},
        gen_case(),
        begin
            {Manifest, Store} = build(Spec, FirstFragment),
            F = Manifest#manifest.first_offset,
            Held = [C || #{id := Id} = C <- chunks(Spec), Id >= F],
            Cut = lists:nth(CutSeed rem (length(Held) - 1) + 1, Held),
            #{id := CutId} = Cut,
            {ok, #{manifest := M, deletions := Dels, created := Created}, Store1} =
                run(Manifest, CutId, Store),
            Kept = [C || #{id := Id} = C <- Held, Id =< CutId],
            #{id := LastId, num := LastNum} = lists:last(Kept),
            OldObjects = live_objects(Manifest, Store),
            NewObjects = live_objects(M, Store1),
            Fragments = fragments(M, Store1),
            ?WHENFAIL(
                ct:pal("Spec ~p~nfirst ~b cut ~b~nresult ~p", [Spec, F, CutId, M]),
                fragment_chunks(Fragments, Store1) =:=
                    [maps:with([id, ts, data], C) || C <- Kept] andalso
                    M#manifest.next_offset =:= LastId + LastNum andalso
                    M#manifest.total_size =:=
                        lists:sum([S || #fragment_ref{size = S} <- Fragments]) andalso
                    M#manifest.first_last_timestamp =:= first_last_timestamp(Fragments, Store1) andalso
                    timestamps_match(M#manifest.entries, Store1) andalso
                    M#manifest.epochs =:= epochs(Kept) andalso
                    lists:sort(Dels) =:= lists:sort(OldObjects -- NewObjects) andalso
                    lists:sort(Created) =:= lists:sort(NewObjects -- OldObjects)
            )
        end
    ).

%% A spec is a list of fragments, each a list of chunks, and a grouping.
gen_case() ->
    ?LET(
        {Frags0, Last, Grouping},
        {
            list(non_empty(list(gen_chunk()))),
            %% The last fragment has two chunks or more, so any first offset
            %% leaves a chunk after the cut.
            ?LET({A, B, Rest}, {gen_chunk(), gen_chunk(), list(gen_chunk())}, [A, B | Rest]),
            oneof([none, 2, 3, {kilo, 2}])
        },
        begin
            Frags = Frags0 ++ [Last],
            ?LET(
                {First, CutSeed},
                {integer(0, length(Frags) - 1), non_neg_integer()},
                {number(Frags, Grouping), First, CutSeed}
            )
        end
    ).

%% `{NumRecords, Size, EpochStep}'.
gen_chunk() ->
    {integer(1, 3), integer(1, 20), frequency([{4, 0}, {1, 1}])}.

%% ------------------------------------------------------------------
%% Building manifests
%% ------------------------------------------------------------------

%% Fragments of one-record, ten-byte chunks in epoch 1.
spec(FragmentSizes, Grouping) ->
    number([[{1, 10, 0} || _ <- lists:seq(1, N)] || N <- FragmentSizes], Grouping).

%% Give every chunk its ID, epoch, timestamp and bytes.
number(Frags, Grouping) ->
    {Numbered, _} = lists:mapfoldl(
        fun(Chunks, {Id0, E0}) ->
            lists:mapfoldl(
                fun({Num, Size, Step}, {Id, E}) ->
                    Epoch = E + Step,
                    {
                        #{
                            id => Id,
                            num => Num,
                            epoch => Epoch,
                            ts => Id * 10,
                            data => binary:copy(<<(Id rem 256)>>, Size)
                        },
                        {Id + Num, Epoch}
                    }
                end,
                {Id0, E0},
                Chunks
            )
        end,
        {0, 1},
        Frags
    ),
    #{fragments => Numbered, grouping => Grouping}.

chunks(#{fragments := Frags}) -> lists:append(Frags).

first_offset(#{fragments := Frags}, First) ->
    #{id := Id} = hd(lists:nth(First + 1, Frags)),
    Id.

%% Upload the fragments and groups to an in-memory store and build the
%% manifest, with retention having removed the fragments before `First'.
build(#{fragments := Frags, grouping := Grouping} = Spec, First) ->
    {FragEntries, Store0} = lists:mapfoldl(fun put_fragment/2, #{}, Frags),
    {RootEntries, Store1} = group(FragEntries, Grouping, Store0),
    F = first_offset(Spec, First),
    Live = lists:nthtail(First, lists:zip(Frags, FragEntries)),
    {_, #entry{first_timestamp = FirstTs, last_timestamp = FirstLastTs}} = hd(Live),
    Held = [C || #{id := Id} = C <- chunks(Spec), Id >= F],
    #{id := LastId, num := LastNum} = lists:last(Held),
    %% Retention removes the root entries entirely below the first offset.
    Root = [E || E <- RootEntries, entry_upper(E, RootEntries, LastId + LastNum) > F],
    Manifest = #manifest{
        first_offset = F,
        first_timestamp = FirstTs,
        first_last_timestamp = FirstLastTs,
        next_offset = LastId + LastNum,
        total_size = lists:sum([S || {_, #entry{size = S}} <- Live]),
        epochs = epochs(Held),
        entries = rabbitmq_stream_s3_manifest:entries(Root)
    },
    ok = rabbitmq_stream_s3_manifest:assert_well_formed(Manifest),
    {Manifest, Store1}.

entry_upper(Entry, Entries, N) ->
    case lists:dropwhile(fun(E) -> E =/= Entry end, Entries) of
        [_, #entry{offset = Next} | _] -> Next;
        [_] -> N
    end.

put_fragment(Chunks, Store) ->
    {Data, Index, _} = lists:foldl(
        fun(#{id := Id, ts := Ts, data := D}, {DataAcc, IdxAcc, Pos}) ->
            {
                <<DataAcc/binary, D/binary>>,
                <<IdxAcc/binary, Id:64, Ts:64/signed, Pos:32>>,
                Pos + byte_size(D)
            }
        end,
        %% Index positions are relative to the end of the object's header, as
        %% rabbitmq_stream_s3_fragment_assembly writes them.
        {<<>>, <<>>, 0},
        Chunks
    ),
    #{id := First, ts := FirstTs} = hd(Chunks),
    #{ts := LastTs} = lists:last(Chunks),
    Uid = rabbitmq_stream_s3:uid(),
    Object = <<?SEGMENT_HEADER/binary, Data/binary, Index/binary>>,
    Size = byte_size(Data),
    Entry = #entry{
        offset = First, first_timestamp = FirstTs, last_timestamp = LastTs, size = Size, uid = Uid
    },
    {Entry, Store#{{fragment, First, Uid} => Object}}.

group(Entries, none, Store) ->
    {Entries, Store};
group(Entries, {kilo, Size}, Store0) ->
    {Groups, Store1} = group(Entries, Size, Store0),
    {Plain, Rest} = lists:splitwith(fun(#entry{kind = K}) -> K =/= fragment end, Groups),
    {Kilos, Store2} = put_groups(Plain, Size, kilo_group, Store1),
    {Kilos ++ Rest, Store2};
group(Entries, Size, Store) ->
    put_groups(Entries, Size, group, Store).

%% Factor the oldest entries into groups of `Size', as rebalancing does, and
%% leave the remainder in the root.
put_groups(Entries, Size, Kind, Store) when length(Entries) > Size ->
    {Children, Rest} = lists:split(Size, Entries),
    {Entry, Store1} = put_group(Kind, Children, Store),
    {More, Store2} = put_groups(Rest, Size, Kind, Store1),
    {[Entry | More], Store2};
put_groups(Entries, _Size, _Kind, Store) ->
    {Entries, Store}.

put_group(Kind, Children, Store) ->
    Uid = rabbitmq_stream_s3:uid(),
    [#entry{offset = First, first_timestamp = FirstTs} | _] = Children,
    #entry{last_timestamp = LastTs} = lists:last(Children),
    Entry = #entry{
        offset = First, first_timestamp = FirstTs, last_timestamp = LastTs, kind = Kind, uid = Uid
    },
    {Entry, Store#{{group, First, Kind, Uid} => rabbitmq_stream_s3_manifest:entries(Children)}}.

%% ------------------------------------------------------------------
%% Running and inspecting
%% ------------------------------------------------------------------

%% Truncate against the store, returning the store with the new objects.
run(Manifest, ChunkId, Store0) ->
    Ref = make_ref(),
    put(Ref, Store0),
    Io = (io(Store0))#{
        write_prefix := fun(#fragment_ref{offset = O} = FRef, Len, Index) ->
            Uid = rabbitmq_stream_s3:uid(),
            S = get(Ref),
            Old = maps:get(fragment_key(FRef), S),
            put(Ref, S#{{fragment, O, Uid} => <<(binary:part(Old, 0, Len))/binary, Index/binary>>}),
            {ok, Uid}
        end,
        write_group := fun(Kind, Children) ->
            {#entry{uid = Uid}, S} = put_group(
                Kind, rabbitmq_stream_s3_manifest:entry_list(Children), get(Ref)
            ),
            put(Ref, S),
            {ok, Uid}
        end
    },
    Result = rabbitmq_stream_s3_truncation:truncate(Manifest, ChunkId, Io),
    {ok, R} = Result,
    {ok, R, erase(Ref)}.

io(Store) ->
    #{
        get_group => fun(GRef) -> {ok, maps:get(group_key(GRef), Store)} end,
        read_index => fun(#fragment_ref{size = Size} = FRef) ->
            Object = maps:get(fragment_key(FRef), Store),
            Start = ?SEGMENT_HEADER_B + Size,
            {ok, binary:part(Object, Start, byte_size(Object) - Start)}
        end,
        write_prefix => fun(_, _, _) -> {error, unexpected} end,
        write_group => fun(_, _) -> {error, unexpected} end
    }.

fragment_key(#fragment_ref{offset = O, uid = U}) -> {fragment, O, U}.
group_key(#group_ref{offset = O, kind = K, uid = U}) -> {group, O, K, U}.

get_group_fun(Store) ->
    fun(GRef) -> {ok, maps:get(group_key(GRef), Store)} end.

fragments(Manifest, Store) ->
    It = rabbitmq_stream_s3_fragment_iterator:init(
        Manifest, Manifest#manifest.first_offset, get_group_fun(Store)
    ),
    iterate(It, []).

iterate(It0, Acc) ->
    case rabbitmq_stream_s3_fragment_iterator:next(It0) of
        {ok, Ref, It} -> iterate(It, [Ref | Acc]);
        end_of_manifest -> lists:reverse(Acc)
    end.

%% The objects a manifest references at or above its first offset: fragments
%% from the first offset on, and every group that holds one of them.
live_objects(Manifest, Store) ->
    F = Manifest#manifest.first_offset,
    [
        R
     || R <- rabbitmq_stream_s3_fragment_iterator:all_refs(Manifest, get_group_fun(Store)),
        case R of
            #fragment_ref{offset = O} -> O >= F;
            #group_ref{} -> true
        end
    ].

%% The chunks the fragments hold, read back from their objects.
fragment_chunks(Fragments, Store) ->
    lists:append([object_chunks(R, Store) || R <- Fragments]).

object_chunks(#fragment_ref{size = Size} = Ref, Store) ->
    Object = maps:get(fragment_key(Ref), Store),
    IndexStart = ?SEGMENT_HEADER_B + Size,
    Index = binary:part(Object, IndexStart, byte_size(Object) - IndexStart),
    Records = [
        {Id, Ts, ?SEGMENT_HEADER_B + Pos}
     || <<Id:64, Ts:64/signed, Pos:32>> <= Index
    ],
    Ends = [P || {_, _, P} <- tl(Records)] ++ [IndexStart],
    [
        #{id => Id, ts => Ts, data => binary:part(Object, Pos, End - Pos)}
     || {{Id, Ts, Pos}, End} <- lists:zip(Records, Ends)
    ].

first_last_timestamp([First | _], Store) ->
    #{ts := Ts} = lists:last(object_chunks(First, Store)),
    Ts.

epochs(Chunks) ->
    lists:reverse(
        lists:foldl(
            fun
                (#{id := Id, epoch := E}, [{E, _} | Acc]) -> [{E, Id} | Acc];
                (#{id := Id, epoch := E}, Acc) -> [{E, Id} | Acc]
            end,
            [],
            Chunks
        )
    ).

%% Whether every entry's first and last timestamps are those of the chunks it
%% holds: a fragment's from its index, a group's from its first and last child.
timestamps_match(Entries, Store) ->
    lists:all(
        fun(Entry) -> entry_timestamps(Entry, Store) =/= mismatch end,
        rabbitmq_stream_s3_manifest:entry_list(Entries)
    ).

entry_timestamps(
    #entry{
        offset = O,
        first_timestamp = FirstTs,
        last_timestamp = LastTs,
        kind = fragment,
        size = Size,
        uid = Uid
    },
    Store
) ->
    Object = maps:get({fragment, O, Uid}, Store),
    Start = ?SEGMENT_HEADER_B + Size,
    Index = binary:part(Object, Start, byte_size(Object) - Start),
    Ts = [T || <<_:64, T:64/signed, _:32>> <= Index],
    case {hd(Ts), lists:last(Ts)} of
        {FirstTs, LastTs} -> {FirstTs, LastTs};
        _ -> mismatch
    end;
entry_timestamps(
    #entry{offset = O, first_timestamp = FirstTs, last_timestamp = LastTs, kind = Kind, uid = Uid},
    Store
) ->
    Children = maps:get({group, O, Kind, Uid}, Store),
    Spans = [
        entry_timestamps(C, Store)
     || C <- rabbitmq_stream_s3_manifest:entry_list(Children)
    ],
    case lists:member(mismatch, Spans) of
        false ->
            {ChildFirst, _} = hd(Spans),
            {_, ChildLast} = lists:last(Spans),
            case {ChildFirst, ChildLast} of
                {FirstTs, LastTs} -> {FirstTs, LastTs};
                _ -> mismatch
            end;
        true ->
            mismatch
    end.

chunk_ids(Manifest, Store) ->
    [Id || #{id := Id} <- fragment_chunks(fragments(Manifest, Store), Store)].
