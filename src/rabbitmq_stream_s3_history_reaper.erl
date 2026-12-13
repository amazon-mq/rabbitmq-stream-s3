%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_history_reaper).
-moduledoc """
Deletes kept manifest roots once the grace period has passed for them.

The writer's replica reader runs `run/1` periodically in a spawned process
when the stream keeps old roots (see `rabbitmq_stream_s3_history`). A run does
three things:

1. Deletes every root whose revision is below the oldest kept root that the
   last committed root records. Those are roots that expired in an earlier run,
   and roots a deposed writer uploaded and never committed. The recorded
   oldest root only moves forward, and a writer builds on the committed root,
   so the oldest root a newer writer keeps is never below it. This means that
   a run on a deposed writer deletes nothing a newer writer keeps.
2. Walks the chain of committed roots forward from the oldest kept root that
   the live manifest records, and finds the roots that have expired. The
   committed root at a revision is the current root or the parent that the
   roots at the next revision name: a writer only builds on a committed root,
   and after a failed commit it reads the committed root again. A root a
   deposed writer uploaded at the same revision names the same parent, so the
   parent ref alone does not tell them apart. A root expires once its child
   was committed more than the grace period ago. The walk lists roots a page
   at a time and stops at the first root that has not expired.
3. Runs the stream's GC sweep, which deletes group objects below the bound the
   last committed root records, when that bound has changed since the last
   sweep that finished.

The writer records the new oldest kept root and the expired resets in the next
commit, so the bound rises only after the roots below it have expired, and the
roots are deleted only once a commit records that they expired.

When the grace period is set back to zero, each commit records itself as the
oldest kept root and deletes the root before it. A run then deletes the roots
below the recorded one, and once that is the current root and nothing is left
below it, reports that the history can be dropped.
""".

-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3, [manifest_ref]).
-import_record(rabbitmq_stream_s3_history, [manifest_history]).
-import_record(rabbitmq_stream_s3_manifest, [root_meta]).

-export([run/1]).

%% Enough for a root's metadata and a few kept resets, so the walk reads one
%% range per root.
-define(META_RANGE_B, 4096).

-type args() :: #{
    stream := stream_id(),
    epoch := rabbitmq_stream_s3:epoch(),
    %% The history of the last committed root, and of the live manifest.
    persisted := #manifest_history{},
    live := #manifest_history{},
    %% The current root, which never expires.
    head := #manifest_ref{},
    grace_period_ms := non_neg_integer(),
    now_ms := integer(),
    %% The bound of the last GC sweep a run made, if any.
    swept_bound := rabbitmq_stream_s3:offset() | undefined
}.

-type result() :: #{
    %% The new oldest kept root and its first entry, and the roots that
    %% expired, oldest first. Empty when none did.
    oldest := {#manifest_ref{}, rabbitmq_stream_s3:offset()},
    expired := [#manifest_ref{}],
    deleted := non_neg_integer(),
    %% No root below the current one is left and the grace period is zero, so
    %% the history can be dropped.
    drained := boolean(),
    swept_bound := rabbitmq_stream_s3:offset() | undefined
}.

-export_type([args/0, result/0]).

-spec run(args()) -> {ok, result()} | {error, term()}.
run(
    #{
        stream := StreamId,
        epoch := Epoch,
        persisted := #manifest_history{oldest = PersistedOldest} = Persisted,
        live := #manifest_history{oldest = LiveOldest, oldest_first = LiveOldestFirst},
        head := Head,
        grace_period_ms := Grace,
        swept_bound := Swept
    } = Args
) ->
    maybe
        {ok, Deleted} ?= delete_below(StreamId, PersistedOldest),
        {ok, Oldest, Expired} ?=
            case Grace of
                %% Each commit records itself as the oldest kept root.
                0 -> {ok, {LiveOldest, LiveOldestFirst}, []};
                _ -> walk_from(Args)
            end,
        {ok, SweptBound} ?=
            sweep(StreamId, Epoch, rabbitmq_stream_s3_history:bound(Persisted), Swept),
        {ok, #{
            oldest => Oldest,
            expired => Expired,
            deleted => Deleted,
            drained => Grace =:= 0 andalso PersistedOldest =:= Head,
            swept_bound => SweptBound
        }}
    end.

%% Delete the roots whose revision is below Oldest's.
delete_below(StreamId, #manifest_ref{revision = Revision}) ->
    delete_below(StreamId, Revision, start, 0).

delete_below(StreamId, OldestRevision, Continuation, N) ->
    Prefix = rabbitmq_stream_s3:root_prefix(StreamId),
    case rabbitmq_stream_s3_api:list(Prefix, Continuation) of
        {ok, Keys, Next} ->
            Below = [K || K <- Keys, revision_of(K) < OldestRevision],
            ok = rabbitmq_stream_s3_reaper:delete_objects_sync(StreamId, root_expiry, Below),
            Done = Next =:= done orelse length(Below) < length(Keys),
            case Done of
                true -> {ok, N + length(Below)};
                false -> delete_below(StreamId, OldestRevision, Next, N + length(Below))
            end;
        {error, _} = Err ->
            Err
    end.

%% Sweep only when the bound changed since the last sweep that finished,
%% because a sweep lists the whole stream. A reset can lower the bound, and
%% the groups below it are reclaimed as it rises again.
sweep(StreamId, Epoch, Bound, Swept) when Bound =/= Swept ->
    case rabbitmq_stream_s3_gc:sweep_stream(StreamId, #{mode => delete, writer_epoch => Epoch}) of
        {ok, _Findings} -> {ok, Bound};
        {error, _} -> {ok, Swept}
    end;
sweep(_StreamId, _Epoch, _Bound, Swept) ->
    {ok, Swept}.

walk_from(#{
    stream := StreamId,
    live := #manifest_history{oldest = Oldest, oldest_first = OldestFirst},
    head := Head,
    grace_period_ms := Grace,
    now_ms := Now
}) ->
    Prefix = rabbitmq_stream_s3:root_prefix(StreamId),
    StartAfter = rabbitmq_stream_s3:manifest_key(StreamId, Oldest),
    ListPage = fun(Continuation) ->
        case rabbitmq_stream_s3_api:list(Prefix, Continuation, #{start_after => StartAfter}) of
            {ok, Keys, Next} -> {ok, [Ref || K <- Keys, {ok, Ref} <- [parse(K)]], Next};
            {error, _} = Err -> Err
        end
    end,
    ReadMeta = fun(Ref) -> read_meta(rabbitmq_stream_s3:manifest_key(StreamId, Ref)) end,
    walk_pages({Oldest, OldestFirst}, ListPage, Head, ReadMeta, Now - Grace).

-doc """
Walk the chain forward from `Oldest` over the roots after it, which
`ListPage` lists a page at a time in key order. The next page is listed only
when the walk reaches the end of the listed roots.
""".
-spec walk_pages(
    {#manifest_ref{}, rabbitmq_stream_s3:offset()},
    fun((start | term()) -> {ok, [#manifest_ref{}], done | term()} | {error, term()}),
    #manifest_ref{},
    fun((#manifest_ref{}) -> {ok, #root_meta{}} | {error, term()}),
    integer()
) -> {ok, {#manifest_ref{}, rabbitmq_stream_s3:offset()}, [#manifest_ref{}]} | {error, term()}.
walk_pages(Oldest, ListPage, Head, ReadMeta, ExpiredBefore) ->
    walk_pages(Oldest, start, [], ListPage, Head, ReadMeta, ExpiredBefore, []).

walk_pages(Tip0, Continuation, Pending, ListPage, Head, ReadMeta, ExpiredBefore, Acc) ->
    maybe
        {ok, Page, Next} ?= ListPage(Continuation),
        Refs = Pending ++ Page,
        {Status, {#manifest_ref{revision = R}, _} = Tip, Expired} ?=
            walk(Tip0, Refs, Head, ReadMeta, ExpiredBefore),
        case Status of
            more when Next =/= done ->
                Rest = [Ref || #manifest_ref{revision = Rev} = Ref <- Refs, Rev > R],
                walk_pages(
                    Tip, Next, Rest, ListPage, Head, ReadMeta, ExpiredBefore, Acc ++ Expired
                );
            _ ->
                {ok, Tip, Acc ++ Expired}
        end
    end.

-doc """
Walk the chain forward from `Oldest`. `Refs` are the roots after it in key
order, and `ReadMeta` reads a root's metadata. A root expires when its child
was committed before `ExpiredBefore`. Returns the first root that has not
expired, with its first entry, and the roots that expired, oldest first. The
status is `more` when the walk reached the end of `Refs` and the chain may
continue in roots after them.
""".
-spec walk(
    {#manifest_ref{}, rabbitmq_stream_s3:offset()},
    [#manifest_ref{}],
    #manifest_ref{},
    fun((#manifest_ref{}) -> {ok, #root_meta{}} | {error, term()}),
    integer()
) ->
    {done | more, {#manifest_ref{}, rabbitmq_stream_s3:offset()}, [#manifest_ref{}]}
    | {error, term()}.
walk(Oldest, Refs, Head, ReadMeta, ExpiredBefore) ->
    walk(Oldest, Refs, Head, ReadMeta, ExpiredBefore, []).

walk({Head, _} = Tip, _Refs, Head, _ReadMeta, _ExpiredBefore, Acc) ->
    {done, Tip, lists:reverse(Acc)};
walk({#manifest_ref{revision = R} = TipRef, _} = Tip, Refs, Head, ReadMeta, ExpiredBefore, Acc) ->
    case committed_at_revision(R + 1, Refs, Head, ReadMeta) of
        {ok, ChildRef} ->
            case ReadMeta(ChildRef) of
                {ok, #root_meta{committed_at = At, first_entry = First}} when At < ExpiredBefore ->
                    Rest = [Ref || #manifest_ref{revision = Rev} = Ref <- Refs, Rev > R + 1],
                    walk({ChildRef, First}, Rest, Head, ReadMeta, ExpiredBefore, [TipRef | Acc]);
                {ok, #root_meta{}} ->
                    {done, Tip, lists:reverse(Acc)};
                {error, _} = Err ->
                    Err
            end;
        none ->
            {more, Tip, lists:reverse(Acc)};
        {error, _} = Err ->
            Err
    end.

%% The committed root at revision Rev: the head, or the parent the roots at
%% the next revision name.
committed_at_revision(Rev, _Refs, #manifest_ref{revision = Rev} = Head, _ReadMeta) ->
    {ok, Head};
committed_at_revision(Rev, Refs, _Head, ReadMeta) ->
    named_parent([Ref || #manifest_ref{revision = R} = Ref <- Refs, R =:= Rev + 1], ReadMeta).

named_parent([], _ReadMeta) ->
    none;
named_parent([Ref | Rest], ReadMeta) ->
    case ReadMeta(Ref) of
        {ok, #root_meta{parent = #manifest_ref{} = Parent}} -> {ok, Parent};
        {ok, #root_meta{}} -> named_parent(Rest, ReadMeta);
        {error, not_found} -> named_parent(Rest, ReadMeta);
        {error, _} = Err -> Err
    end.

%% Read a root's metadata, from a range of the object when it holds it.
read_meta(Key) ->
    case rabbitmq_stream_s3_api:get_range(Key, {0, ?META_RANGE_B - 1}) of
        {ok, Data} ->
            case rabbitmq_stream_s3_manifest:parse_root_meta(Data) of
                {ok, Meta, _History} ->
                    {ok, Meta};
                incomplete ->
                    maybe
                        {ok, All} ?= rabbitmq_stream_s3_api:get(Key),
                        {ok, Meta, _} ?= rabbitmq_stream_s3_manifest:parse_root_meta(All),
                        {ok, Meta}
                    end
            end;
        {error, _} = Err ->
            Err
    end.

parse(Key) ->
    case binary:split(Key, <<"/metadata/">>) of
        [_, Filename] -> rabbitmq_stream_s3:parse_root_filename(Filename);
        _ -> error
    end.

revision_of(Key) ->
    case parse(Key) of
        {ok, #manifest_ref{revision = R}} -> R;
        error -> infinity
    end.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

ref(R) -> #manifest_ref{revision = R, epoch = 1, uid = R}.
loser(R) -> #manifest_ref{revision = R, epoch = 1, uid = 1000 + R}.

meta(Parent, At, First) ->
    {ok, #root_meta{parent = Parent, committed_at = At, first_entry = First}}.

%% Roots 1 to 5 committed at times 10 to 50. A deposed writer uploaded a root at
%% revision 3 on root 2 too, earlier and with a higher first entry.
metas() ->
    #{
        ref(2) => meta(ref(1), 20, 200),
        loser(3) => meta(ref(2), 25, 900),
        ref(3) => meta(ref(2), 30, 300),
        ref(4) => meta(ref(3), 40, 400),
        ref(5) => meta(ref(4), 50, 500)
    }.

read(Ref) -> maps:get(Ref, metas(), {error, not_found}).

refs() -> [ref(2), loser(3), ref(3), ref(4), ref(5)].

walk_stops_at_the_first_kept_root_test() ->
    %% Roots expire when their child was committed before 31: roots 1 and 2.
    ?assertEqual(
        {done, {ref(3), 300}, [ref(1), ref(2)]},
        walk({ref(1), 100}, refs(), ref(5), fun read/1, 31)
    ).

walk_follows_the_committed_root_test() ->
    %% The uncommitted root at revision 3 names root 2 as its parent like the
    %% committed one, and was committed first. The roots at revision 4 name the
    %% committed one, so root 2 has not expired at 27.
    ?assertEqual(
        {done, {ref(2), 200}, [ref(1)]}, walk({ref(1), 100}, refs(), ref(5), fun read/1, 27)
    ).

walk_never_expires_the_head_test() ->
    ?assertEqual(
        {done, {ref(5), 500}, [ref(1), ref(2), ref(3), ref(4)]},
        walk({ref(1), 100}, refs(), ref(5), fun read/1, 1000)
    ).

walk_reports_the_end_of_the_listed_roots_test() ->
    ?assertEqual(
        {more, {ref(2), 200}, [ref(1)]},
        walk({ref(1), 100}, [ref(2), loser(3)], ref(5), fun read/1, 1000)
    ).

%% Pages that split the roots at one revision and the roots that name a parent.
walk_pages_lists_more_only_when_needed_test() ->
    Pages = #{
        start => {[ref(2), loser(3)], p2}, p2 => {[ref(3)], p3}, p3 => {[ref(4), ref(5)], done}
    },
    Listed = ets:new(listed, [public]),
    ListPage = fun(C) ->
        ets:insert(Listed, {C}),
        {Refs, Next} = maps:get(C, Pages),
        {ok, Refs, Next}
    end,
    ?assertEqual(
        {ok, {ref(5), 500}, [ref(1), ref(2), ref(3), ref(4)]},
        walk_pages({ref(1), 100}, ListPage, ref(5), fun read/1, 1000)
    ),
    ets:delete_all_objects(Listed),
    ?assertEqual(
        {ok, {ref(1), 100}, []}, walk_pages({ref(1), 100}, ListPage, ref(5), fun read/1, 0)
    ),
    ?assertEqual([{start}], ets:tab2list(Listed)).

walk_stops_when_nothing_expired_test() ->
    ?assertEqual({done, {ref(1), 100}, []}, walk({ref(1), 100}, refs(), ref(5), fun read/1, 0)).

-endif.
