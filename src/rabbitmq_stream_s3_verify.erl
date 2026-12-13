%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_verify).
-moduledoc """
Checks a stream's remote tier against its current manifest, for the
`stream_s3_verify` CLI command.

It walks the tree of the committed root, lists the stream's prefix, and
reports the referenced objects that are missing and the objects that the root
does not reference. It reads the remote tier and Khepri, and changes nothing,
so it does not trust the plugin's own state.

A missing object means lost data. Fragments below the manifest's first offset
are not checked: retention deletes them while a group that holds them can
still be referenced. An object the root does not reference is not an error:
it can be an upload that a later commit will reference, an object a kept root
references when a grace period is set, or an orphan that GC reclaims.

The writer can commit while the check runs, and a commit can delete objects
the earlier root referenced. The check reads the current root again after the
listing, and starts over when it changed.
""".

-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3, [fragment_ref, manifest_ref, group_ref]).
-import_record(rabbitmq_stream_s3_manifest, [manifest]).

-export([verify/2, verify_for/1]).

-define(ATTEMPTS, 3).
%% Unreferenced keys reported by name; the rest are counted.
-define(MAX_LISTED, 20).

-doc "Check the stream's remote tier against its current manifest.".
-spec verify(rabbit_types:vhost(), binary()) -> {ok, map()} | {error, term()}.
verify(VHost, Name) ->
    case rabbitmq_stream_s3_replica_reader:resolve_stream_id(VHost, Name) of
        {ok, StreamId} -> verify_for(StreamId);
        {error, _} = Err -> Err
    end.

-spec verify_for(stream_id()) -> {ok, map()} | {error, term()}.
verify_for(StreamId) ->
    verify_for(StreamId, ?ATTEMPTS).

verify_for(_StreamId, 0) ->
    {error, stream_changed_during_verification};
verify_for(StreamId, Attempts) ->
    maybe
        {ok, Ref} ?= current(StreamId),
        {ok, Manifest} ?= read_root(StreamId, Ref),
        {ok, Referenced, MissingGroups} ?= referenced(StreamId, Manifest),
        {ok, Listed} ?= list_all(rabbitmq_stream_s3:stream_prefix(StreamId)),
        {ok, Ref} ?= current(StreamId),
        {ok, report(StreamId, Ref, Manifest, Referenced, MissingGroups, Listed)}
    else
        %% The root changed during the check, or was replaced and deleted
        %% before it could be read.
        {ok, #manifest_ref{}} -> verify_for(StreamId, Attempts - 1);
        {error, {root_not_found, _}} -> verify_for(StreamId, Attempts - 1);
        {error, _} = Err -> Err
    end.

current(StreamId) ->
    case rabbitmq_stream_s3_db:get_consistent(StreamId) of
        {ok, #{uid := Uid, epoch := Epoch, revision := Revision}} ->
            {ok, #manifest_ref{revision = Revision, epoch = Epoch, uid = Uid}};
        {error, not_found} ->
            {error, {not_found, StreamId}};
        {error, _} = Err ->
            Err
    end.

read_root(StreamId, Ref) ->
    case rabbitmq_stream_s3_api:get(rabbitmq_stream_s3:manifest_key(StreamId, Ref)) of
        {ok, Data} -> {ok, rabbitmq_stream_s3_manifest:parse_root(Data)};
        {error, not_found} -> {error, {root_not_found, Ref}};
        {error, _} = Err -> Err
    end.

%% The keys of every object the root's tree references, at or above the first
%% offset for fragments, and the groups that could not be read because they
%% are missing. A group that cannot be read for another reason fails the check,
%% because its children cannot be checked.
referenced(StreamId, #manifest{first_offset = First} = Manifest) ->
    GetGroup = rabbitmq_stream_s3_group_store:get_group_fun(StreamId),
    Missing = ets:new(missing_groups, [set, private]),
    Get = fun(GroupRef) ->
        case GetGroup(GroupRef) of
            {ok, _} = Ok ->
                Ok;
            {error, not_found} ->
                true = ets:insert(Missing, {GroupRef}),
                {ok, <<>>};
            {error, Reason} ->
                throw({group_fetch_failed, GroupRef, Reason})
        end
    end,
    try rabbitmq_stream_s3_fragment_iterator:all_refs(Manifest, Get) of
        Refs ->
            Live = [R || R <- Refs, not is_below(R, First)],
            Keys = [rabbitmq_stream_s3:ref_key(StreamId, R) || R <- Live],
            MissingGroups = [
                rabbitmq_stream_s3:ref_key(StreamId, G)
             || {G} <- ets:tab2list(Missing)
            ],
            {ok, Keys, MissingGroups}
    catch
        throw:{group_fetch_failed, _, _} = Reason -> {error, Reason}
    after
        ets:delete(Missing)
    end.

is_below(#fragment_ref{offset = Offset}, First) -> Offset < First;
is_below(#group_ref{}, _First) -> false.

list_all(Prefix) ->
    list_all(Prefix, start, []).

list_all(Prefix, Continuation, Acc) ->
    case rabbitmq_stream_s3_api:list(Prefix, Continuation) of
        {ok, Keys, done} -> {ok, lists:append(lists:reverse([Keys | Acc]))};
        {ok, Keys, Next} -> list_all(Prefix, Next, [Keys | Acc]);
        {error, _} = Err -> Err
    end.

report(StreamId, Ref, Manifest, Referenced, MissingGroups, Listed) ->
    ListedSet = sets:from_list(Listed, [{version, 2}]),
    ReferencedSet = sets:from_list(Referenced, [{version, 2}]),
    Missing = lists:usort(
        [K || K <- Referenced, not sets:is_element(K, ListedSet)] ++ MissingGroups
    ),
    Unreferenced = lists:sort([
        K
     || K <- Listed, is_data_or_group(K), not sets:is_element(K, ReferencedSet)
    ]),
    #manifest_ref{revision = Revision, epoch = Epoch} = Ref,
    #{
        stream => StreamId,
        revision => Revision,
        epoch => Epoch,
        first_offset => Manifest#manifest.first_offset,
        next_offset => Manifest#manifest.next_offset,
        history => Manifest#manifest.history =/= undefined,
        referenced => length(Referenced),
        listed => length(Listed),
        missing => Missing,
        unreferenced_count => length(Unreferenced),
        unreferenced => lists:sublist(Unreferenced, ?MAX_LISTED)
    }.

%% Fragments and groups. Roots are not part of a tree.
is_data_or_group(Key) ->
    case rabbitmq_stream_s3:split_key(Key) of
        {_StreamId, <<"data/", _/binary>>} -> true;
        {_StreamId, <<"metadata/root.", _/binary>>} -> false;
        {_StreamId, <<"metadata/", _/binary>>} -> true;
        _ -> false
    end.
