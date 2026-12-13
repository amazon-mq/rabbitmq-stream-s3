%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_history_cli).
-moduledoc """
Reads a stream's kept manifest roots for the `stream_s3_history`,
`stream_s3_inspect` and `stream_s3_diff` CLI commands.

Every function reads the remote tier directly and changes nothing. A root's
key holds its revision, so a LIST returns the roots in commit order. Roots a
deposed writer uploaded and never committed are listed too and marked as not
committed: the committed root at a revision is the current root, or the
parent that the roots at the next revision name.
""".

-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3, [manifest_ref, group_ref]).
-import_record(rabbitmq_stream_s3_history, [manifest_history]).
-import_record(rabbitmq_stream_s3_manifest, [root_meta, manifest]).

-export([
    history/3,
    history_for/2,
    inspect/3,
    inspect_for/2,
    diff/4,
    diff_for/3
]).

-type root_info() :: #{atom() => term()}.
-type selector() :: current | {revision, non_neg_integer()} | {at, integer()}.

-export_type([root_info/0, selector/0]).

%% ------------------------------------------------------------------
%% Entry points, by vhost and stream name
%% ------------------------------------------------------------------

-doc "The stream's most recent `Limit` roots, oldest first.".
-spec history(rabbit_types:vhost(), binary(), pos_integer()) ->
    {ok, [root_info()]} | {error, term()}.
history(VHost, Name, Limit) ->
    with_stream(VHost, Name, fun(StreamId) -> history_for(StreamId, Limit) end).

-doc "The stream's root at the selected point, with its history, epochs and entries.".
-spec inspect(rabbit_types:vhost(), binary(), selector()) -> {ok, map()} | {error, term()}.
inspect(VHost, Name, Selector) ->
    with_stream(VHost, Name, fun(StreamId) -> inspect_for(StreamId, Selector) end).

-doc "What changed in the stream's root between two revisions.".
-spec diff(rabbit_types:vhost(), binary(), non_neg_integer(), non_neg_integer()) ->
    {ok, map()} | {error, term()}.
diff(VHost, Name, RevisionA, RevisionB) ->
    with_stream(VHost, Name, fun(StreamId) -> diff_for(StreamId, RevisionA, RevisionB) end).

%% ------------------------------------------------------------------
%% Entry points, by stream ID
%% ------------------------------------------------------------------

-spec history_for(stream_id(), pos_integer()) -> {ok, [root_info()]} | {error, term()}.
history_for(StreamId, Limit) ->
    maybe
        {ok, Refs} ?= list_roots(StreamId),
        {ok, Head} ?= current(StreamId),
        Recent = lists:nthtail(max(0, length(Refs) - Limit), Refs),
        {ok, Roots} ?= read_all(StreamId, Recent),
        Committed = committed(Head, Roots),
        {ok, [
            info(StreamId, Ref, M, Meta, sets:is_element(Ref, Committed))
         || {Ref, M, Meta} <- Roots
        ]}
    end.

-spec inspect_for(stream_id(), selector()) -> {ok, map()} | {error, term()}.
inspect_for(StreamId, Selector) ->
    maybe
        {ok, Ref} ?= select(StreamId, Selector),
        {ok, {Ref, M, Meta}} ?= read_root(StreamId, Ref),
        {ok, Head} ?= current(StreamId),
        {ok, (info(StreamId, Ref, M, Meta, is_committed(StreamId, Ref, Head)))#{
            epochs => epochs_info(M#manifest.epochs),
            history => history_info(M#manifest.history),
            entries => entries(StreamId, M#manifest.entries)
        }}
    end.

-spec diff_for(stream_id(), non_neg_integer(), non_neg_integer()) -> {ok, map()} | {error, term()}.
diff_for(StreamId, RevisionA, RevisionB) ->
    maybe
        {ok, RefA} ?= select(StreamId, {revision, RevisionA}),
        {ok, RefB} ?= select(StreamId, {revision, RevisionB}),
        {ok, {RefA, A, MetaA}} ?= read_root(StreamId, RefA),
        {ok, {RefB, B, MetaB}} ?= read_root(StreamId, RefB),
        EntriesA = entries(StreamId, A#manifest.entries),
        EntriesB = entries(StreamId, B#manifest.entries),
        Fields = [
            #{field => F, a => field(F, A, MetaA), b => field(F, B, MetaB)}
         || F <- [
                first_offset, next_offset, total_size, first_entry, epochs, history_first
            ],
            field(F, A, MetaA) =/= field(F, B, MetaB)
        ],
        {ok, #{
            a => info(StreamId, RefA, A, MetaA, undefined),
            b => info(StreamId, RefB, B, MetaB, undefined),
            changed => Fields,
            removed => [E || E <- EntriesA, not lists:member(E, EntriesB)],
            added => [E || E <- EntriesB, not lists:member(E, EntriesA)]
        }}
    end.

%% ------------------------------------------------------------------
%% Internal
%% ------------------------------------------------------------------

with_stream(VHost, Name, Fun) ->
    case rabbitmq_stream_s3_replica_reader:resolve_stream_id(VHost, Name) of
        {ok, StreamId} -> Fun(StreamId);
        {error, _} = Err -> Err
    end.

%% The committed root Khepri records.
current(StreamId) ->
    case rabbitmq_stream_s3_db:get(StreamId) of
        {ok, #{uid := Uid, epoch := Epoch, revision := Revision}} ->
            {ok, #manifest_ref{revision = Revision, epoch = Epoch, uid = Uid}};
        {error, not_found} ->
            {error, {not_found, StreamId}};
        {error, _} = Err ->
            Err
    end.

list_roots(StreamId) ->
    list_roots(rabbitmq_stream_s3:root_prefix(StreamId), start, []).

list_roots(Prefix, Continuation, Acc) ->
    case rabbitmq_stream_s3_api:list(Prefix, Continuation) of
        {ok, Keys, Next} ->
            Refs = [Ref || K <- Keys, {ok, Ref} <- [parse(K)]],
            case Next of
                done -> {ok, lists:append(lists:reverse([Refs | Acc]))};
                _ -> list_roots(Prefix, Next, [Refs | Acc])
            end;
        {error, _} = Err ->
            Err
    end.

parse(Key) ->
    case binary:split(Key, <<"/metadata/">>) of
        [_, Filename] -> rabbitmq_stream_s3:parse_root_filename(Filename);
        _ -> error
    end.

read_root(StreamId, Ref) ->
    case rabbitmq_stream_s3_api:get(rabbitmq_stream_s3:manifest_key(StreamId, Ref)) of
        {ok, Data} ->
            {ok, Meta, _History} = rabbitmq_stream_s3_manifest:parse_root_meta(Data),
            {ok, {Ref, rabbitmq_stream_s3_manifest:parse_root(Data), Meta}};
        {error, _} = Err ->
            Err
    end.

read_all(StreamId, Refs) ->
    read_all(StreamId, Refs, []).

read_all(_StreamId, [], Acc) ->
    {ok, lists:reverse(Acc)};
read_all(StreamId, [Ref | Rest], Acc) ->
    case read_root(StreamId, Ref) of
        {ok, Root} -> read_all(StreamId, Rest, [Root | Acc]);
        %% Deleted since the LIST.
        {error, not_found} -> read_all(StreamId, Rest, Acc);
        {error, _} = Err -> Err
    end.

%% The roots on the chain from the current root back through the parents that
%% were read.
committed(Head, Roots) ->
    Parents = maps:from_list([{Ref, Meta#root_meta.parent} || {Ref, _M, Meta} <- Roots]),
    committed(Head, Parents, sets:new([{version, 2}])).

committed(undefined, _Parents, Acc) ->
    Acc;
committed(Ref, Parents, Acc) ->
    case Parents of
        #{Ref := Parent} -> committed(Parent, Parents, sets:add_element(Ref, Acc));
        #{} -> Acc
    end.

%% Whether a root is committed: it is the current root, or a root at the next
%% revision names it as its parent.
is_committed(_StreamId, Head, Head) ->
    true;
is_committed(StreamId, #manifest_ref{revision = R} = Ref, _Head) ->
    case list_roots(StreamId) of
        {ok, Refs} ->
            case
                read_all(StreamId, [X || #manifest_ref{revision = Rev} = X <- Refs, Rev =:= R + 1])
            of
                {ok, Next} ->
                    lists:any(fun({_, _, Meta}) -> Meta#root_meta.parent =:= Ref end, Next);
                {error, _} ->
                    false
            end;
        {error, _} ->
            false
    end.

select(StreamId, current) ->
    current(StreamId);
select(StreamId, {revision, Revision}) ->
    maybe
        {ok, Refs} ?= list_roots(StreamId),
        {ok, Head} ?= current(StreamId),
        {ok, Ref} ?= committed_at(StreamId, Revision, Refs, Head),
        {ok, Ref}
    else
        none -> {error, {no_committed_root_at_revision, Revision}};
        {error, _} = Err -> Err
    end;
select(StreamId, {at, Ms}) ->
    maybe
        {ok, Refs} ?= list_roots(StreamId),
        {ok, #manifest_ref{revision = HeadRevision} = Head} ?= current(StreamId),
        Revisions = lists:usort([R || #manifest_ref{revision = R} <- Refs, R =< HeadRevision]),
        Committed = fun(Revision) -> committed_at(StreamId, Revision, Refs, Head) end,
        {ok, #manifest_ref{} = Ref} ?=
            last_committed_by(StreamId, list_to_tuple(Revisions), Committed, Ms),
        {ok, Ref}
    else
        {ok, none} -> {error, {no_root_at, Ms}};
        {error, _} = Err -> Err
    end.

%% The last committed root with a commit time at or before Ms, or none, by
%% binary search over the revisions. Commit times rise with the revision,
%% except that each is the clock of the node that committed the root, so they
%% are approximate around a change of writer. A revision whose committed root
%% cannot be found is passed over: the later revisions are searched first, and
%% the earlier ones only when none of the later roots qualifies.
last_committed_by(StreamId, Revisions, Committed, Ms) ->
    last_committed_by(StreamId, Revisions, Committed, Ms, 1, tuple_size(Revisions), none).

last_committed_by(_StreamId, _Revisions, _Committed, _Ms, Lo, Hi, Found) when Lo > Hi ->
    {ok, Found};
last_committed_by(StreamId, Revisions, Committed, Ms, Lo, Hi, Found) ->
    Mid = (Lo + Hi) div 2,
    Search = fun(L, H, F) -> last_committed_by(StreamId, Revisions, Committed, Ms, L, H, F) end,
    case Committed(element(Mid, Revisions)) of
        {ok, Ref} ->
            case read_root(StreamId, Ref) of
                {ok, {_, _, #root_meta{committed_at = At}}} when At =< Ms ->
                    Search(Mid + 1, Hi, Ref);
                {ok, _} ->
                    Search(Lo, Mid - 1, Found);
                {error, not_found} ->
                    skip_revision(Search, Lo, Mid, Hi, Found);
                {error, _} = Err ->
                    Err
            end;
        none ->
            skip_revision(Search, Lo, Mid, Hi, Found);
        {error, _} = Err ->
            Err
    end.

skip_revision(Search, Lo, Mid, Hi, Found) ->
    case Search(Mid + 1, Hi, none) of
        {ok, none} -> Search(Lo, Mid - 1, Found);
        Other -> Other
    end.

%% The committed root at a revision: the current root, or the parent the roots
%% at the next revision name. A writer only builds on a committed root, so a
%% root a deposed writer uploaded is never named. None when no root at the next
%% revision is left.
committed_at(_StreamId, Revision, _Refs, #manifest_ref{revision = Revision} = Head) ->
    {ok, Head};
committed_at(_StreamId, Revision, _Refs, #manifest_ref{revision = HeadRevision}) when
    Revision > HeadRevision
->
    none;
committed_at(StreamId, Revision, Refs, _Head) ->
    Next = [Ref || #manifest_ref{revision = R} = Ref <- Refs, R =:= Revision + 1],
    case read_all(StreamId, Next) of
        {ok, [{_, _, #root_meta{parent = #manifest_ref{} = Parent}} | _]} ->
            case lists:member(Parent, Refs) of
                true -> {ok, Parent};
                false -> none
            end;
        {ok, _} ->
            none;
        {error, _} = Err ->
            Err
    end.

info(StreamId, Ref, #manifest{} = M, #root_meta{} = Meta, Committed) ->
    #manifest_ref{revision = Revision, epoch = Epoch, uid = Uid} = Ref,
    #{
        key => rabbitmq_stream_s3:manifest_key(StreamId, Ref),
        revision => Revision,
        epoch => Epoch,
        uid => rabbitmq_stream_s3:format_uid(Uid),
        committed => Committed,
        committed_at => Meta#root_meta.committed_at,
        parent => parent_revision(Meta#root_meta.parent),
        reset => Meta#root_meta.reset,
        first_entry => Meta#root_meta.first_entry,
        first_offset => M#manifest.first_offset,
        next_offset => M#manifest.next_offset,
        total_size => M#manifest.total_size,
        entries => byte_size(M#manifest.entries) div ?ENTRY_B,
        history_first => history_first(M#manifest.history)
    }.

parent_revision(undefined) -> none;
parent_revision(#manifest_ref{revision = R}) -> R.

history_first(undefined) -> none;
history_first(#manifest_history{} = H) -> rabbitmq_stream_s3_history:bound(H).

history_info(undefined) ->
    none;
history_info(#manifest_history{
    first = First, oldest = Oldest, oldest_first = OldestFirst, resets = Resets
}) ->
    #{
        first => First,
        oldest => Oldest#manifest_ref.revision,
        oldest_first => OldestFirst,
        resets => [#{first_entry => F, revision => R#manifest_ref.revision} || {F, R} <- Resets]
    }.

field(first_entry, _M, Meta) -> Meta#root_meta.first_entry;
field(history_first, M, _Meta) -> history_first(M#manifest.history);
field(first_offset, M, _Meta) -> M#manifest.first_offset;
field(next_offset, M, _Meta) -> M#manifest.next_offset;
field(total_size, M, _Meta) -> M#manifest.total_size;
field(epochs, M, _Meta) -> epochs_info(M#manifest.epochs).

epochs_info(Epochs) ->
    [#{epoch => E, last_chunk_id => C} || {E, C} <- Epochs].

entries(StreamId, Entries) ->
    [
        #{
            offset => Offset,
            kind => kind(Kind),
            uid => rabbitmq_stream_s3:format_uid(Uid),
            size => Size,
            first_timestamp => FirstTs,
            last_timestamp => LastTs,
            key => entry_key(StreamId, Offset, Kind, Uid)
        }
     || <<Offset:64/unsigned, FirstTs:64/signed, LastTs:64/signed, Kind:8/unsigned,
            Size:40/unsigned, Uid:32/unsigned>> <= Entries
    ].

entry_key(StreamId, Offset, ?MANIFEST_KIND_FRAGMENT, Uid) ->
    rabbitmq_stream_s3:fragment_key(StreamId, Offset, Uid);
entry_key(StreamId, Offset, Kind, Uid) ->
    rabbitmq_stream_s3:group_key(StreamId, #group_ref{offset = Offset, kind = Kind, uid = Uid}).

kind(?MANIFEST_KIND_FRAGMENT) -> fragment;
kind(?MANIFEST_KIND_GROUP) -> group;
kind(?MANIFEST_KIND_KILO_GROUP) -> kilo_group;
kind(?MANIFEST_KIND_MEGA_GROUP) -> mega_group.
