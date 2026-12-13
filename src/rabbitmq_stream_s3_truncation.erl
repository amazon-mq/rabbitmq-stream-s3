%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_truncation).
-moduledoc """
Cuts the tail of a manifest after a chunk.

Reconciliation with a new leader's log (`rabbitmq_stream_s3_timeline`) finds
the last manifest chunk on the leader's timeline. Everything after that chunk
is cut: entries entirely after it are dropped, a fragment that holds chunks on
both sides of the cut is replaced by a new fragment object holding its prefix,
and every group that holds the replaced fragment is replaced by a new group
object. Objects are never rewritten in place.

The module does not perform I/O itself. The caller passes the functions that
read group objects and fragment indexes and write new objects, and deletes the
returned objects after it has committed the new manifest.
""".

-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3, [fragment_ref, group_ref]).
-import_record(rabbitmq_stream_s3_manifest, [entry, manifest]).

-export([truncate/3]).

-export_type([io/0, result/0]).

-type io() :: #{
    %% The entries of a group object.
    get_group := fun(
        (#group_ref{}) -> {ok, rabbitmq_stream_s3_manifest:entries()} | {error, term()}
    ),
    %% The index records at the end of a fragment object.
    read_index := fun((#fragment_ref{}) -> {ok, binary()} | {error, term()}),
    %% Write a new fragment object from the first `Length' bytes of a fragment
    %% object (its header and the chunks to keep) followed by `IndexRecords'.
    write_prefix := fun(
        (#fragment_ref{}, Length :: pos_integer(), IndexRecords :: binary()) ->
            {ok, rabbitmq_stream_s3:uid()} | {error, term()}
    ),
    %% Write a new group object of this kind holding these entries.
    write_group := fun(
        (rabbitmq_stream_s3:group_kind(), rabbitmq_stream_s3_manifest:entries()) ->
            {ok, rabbitmq_stream_s3:uid()} | {error, term()}
    )
}.

-type result() :: #{
    manifest := #manifest{},
    %% The objects the new manifest no longer references, to delete after it
    %% is committed.
    deletions := [#fragment_ref{} | #group_ref{}],
    %% The new objects the new manifest references.
    created := [#fragment_ref{} | #group_ref{}]
}.

-record(cut, {
    entries :: [#entry{}],
    next_offset :: rabbitmq_stream_s3:offset(),
    last_timestamp :: osiris:timestamp(),
    removed_bytes = 0 :: non_neg_integer(),
    deletions = [] :: [#fragment_ref{} | #group_ref{}],
    created = [] :: [#fragment_ref{} | #group_ref{}],
    %% The first offset and the new last timestamp of the fragment that was
    %% replaced by its prefix, if any.
    replaced = none :: none | {rabbitmq_stream_s3:offset(), osiris:timestamp()}
}).

-doc """
Cut the manifest after chunk `ChunkId`, which must be a chunk the manifest
holds other than its last. The new manifest holds the chunks in
`[first_offset, H)`, where `H` is the offset that follows `ChunkId`, and its
epoch history ends at `ChunkId`.

Fails if an object cannot be read or written. The failure lists the objects
written before it, which no manifest references, for the caller to delete.
""".
-spec truncate(#manifest{}, rabbitmq_stream_s3:offset(), io()) ->
    {ok, result()} | {error, term(), [#fragment_ref{} | #group_ref{}]}.
truncate(
    #manifest{
        first_offset = F,
        next_offset = N,
        first_last_timestamp = FirstLastTs0,
        total_size = TotalSize,
        epochs = Epochs,
        entries = Entries
    } = Manifest,
    ChunkId,
    Io
) when ChunkId >= F andalso ChunkId < N ->
    try
        NewEpochs = cut_epochs(Epochs, ChunkId),
        {NewEpochs, cut(Entries, ChunkId, N, Io)}
    of
        {NewEpochs, #cut{
            entries = NewEntries,
            next_offset = NewNext,
            removed_bytes = Removed,
            deletions = Deletions,
            created = Created,
            replaced = Replaced
        }} ->
            FirstLastTs =
                case Replaced of
                    {F, LastTs} -> LastTs;
                    _ -> FirstLastTs0
                end,
            New = Manifest#manifest{
                next_offset = NewNext,
                first_last_timestamp = FirstLastTs,
                total_size = TotalSize - Removed,
                epochs = NewEpochs,
                entries = rabbitmq_stream_s3_manifest:entries(NewEntries)
            },
            ok = rabbitmq_stream_s3_manifest:assert_well_formed(New),
            {ok, #{manifest => New, deletions => Deletions, created => Created}}
    catch
        throw:{truncation_failed, Reason} ->
            {error, Reason, []};
        throw:{truncation_failed, Reason, Created} ->
            {error, Reason, Created}
    end.

%% Keep the epochs up to the one that holds the cut chunk, which now ends at
%% the cut chunk.
cut_epochs([{E, LastChId} | Rest], ChunkId) when LastChId < ChunkId ->
    [{E, LastChId} | cut_epochs(Rest, ChunkId)];
cut_epochs([{E, _} | _], ChunkId) ->
    [{E, ChunkId}];
cut_epochs([], ChunkId) ->
    throw({truncation_failed, {no_epoch_history, ChunkId}}).

%% Cut an entries array after the chunk. `Upper' is the offset that follows the
%% array's last entry: the next entry's offset at the parent level, or the
%% manifest's next offset.
cut(Entries, ChunkId, Upper, Io) ->
    %% The entry that holds the chunk is the last one starting at or below it.
    {Upto, Dropped} = lists:splitwith(
        fun(#entry{offset = O}) -> O =< ChunkId end,
        rabbitmq_stream_s3_manifest:entry_list(Entries)
    ),
    {Kept, [Entry]} = lists:split(length(Upto) - 1, Upto),
    EntryUpper =
        case Dropped of
            [] -> Upper;
            [#entry{offset = NextOffset} | _] -> NextOffset
        end,
    {DroppedRefs, DroppedBytes} = dropped(Dropped, Io),
    #cut{entries = NewEntry, removed_bytes = Removed, deletions = Deletions} =
        Cut = cut_entry(Entry, ChunkId, EntryUpper, Io),
    Cut#cut{
        entries = Kept ++ NewEntry,
        removed_bytes = Removed + DroppedBytes,
        deletions = Deletions ++ DroppedRefs
    }.

cut_entry(#entry{kind = fragment, last_timestamp = LastTs} = Entry, ChunkId, Upper, Io) ->
    #fragment_ref{offset = Offset, size = Size} =
        Ref = rabbitmq_stream_s3_manifest:entry_ref(Entry),
    Index = io(read_index, [Ref], Io),
    case split_index(Index, ChunkId, <<>>) of
        last ->
            %% The cut is on the fragment's boundary.
            #cut{entries = [Entry], next_offset = Upper, last_timestamp = LastTs};
        {Keep, KeptLastTs, NextOffset, NextPos} ->
            %% Index positions are relative to the end of the object's header,
            %% so the first cut chunk starts `NextPos' bytes into the data.
            NewUid = io(write_prefix, [Ref, ?SEGMENT_HEADER_B + NextPos, Keep], Io),
            NewSize = NextPos,
            NewRef = #fragment_ref{offset = Offset, uid = NewUid, size = NewSize},
            #cut{
                entries = [Entry#entry{last_timestamp = KeptLastTs, size = NewSize, uid = NewUid}],
                next_offset = NextOffset,
                last_timestamp = KeptLastTs,
                removed_bytes = Size - NewSize,
                deletions = [Ref],
                created = [NewRef],
                replaced = {Offset, KeptLastTs}
            }
    end;
cut_entry(#entry{last_timestamp = LastTs} = Entry, ChunkId, Upper, Io) ->
    #group_ref{kind = Kind} = GroupRef = rabbitmq_stream_s3_manifest:entry_ref(Entry),
    Children = io(get_group, [GroupRef], Io),
    ChildList = rabbitmq_stream_s3_manifest:entry_list(Children),
    case cut(Children, ChunkId, Upper, Io) of
        #cut{entries = ChildList} = Cut ->
            %% The cut is on the group's boundary.
            Cut#cut{entries = [Entry], last_timestamp = LastTs};
        #cut{entries = NewChildren, last_timestamp = NewLastTs, deletions = D, created = C} = Cut ->
            %% Every object this cut wrote so far is below this group.
            NewUid =
                try
                    io(write_group, [Kind, rabbitmq_stream_s3_manifest:entries(NewChildren)], Io)
                catch
                    throw:{truncation_failed, Reason} ->
                        throw({truncation_failed, Reason, C})
                end,
            Cut#cut{
                entries = [Entry#entry{last_timestamp = NewLastTs, uid = NewUid}],
                deletions = [GroupRef | D],
                created = [GroupRef#group_ref{uid = NewUid} | C]
            }
    end.

%% Split a fragment's index after the record for the chunk. Returns `last' when
%% the chunk is the fragment's last, and otherwise the records to keep, the
%% last kept timestamp, and the offset and position of the first chunk cut.
split_index(<<ChunkId:64/unsigned, _Ts:64/signed, _Pos:32/unsigned>>, ChunkId, _Acc) ->
    last;
split_index(
    <<ChunkId:64/unsigned, Ts:64/signed, Pos:32/unsigned, NextOffset:64/unsigned, _:64/signed,
        NextPos:32/unsigned, _/binary>>,
    ChunkId,
    Acc
) ->
    {<<Acc/binary, ChunkId:64/unsigned, Ts:64/signed, Pos:32/unsigned>>, Ts, NextOffset, NextPos};
split_index(<<Record:?INDEX_RECORD_B/binary, Rest/binary>>, ChunkId, Acc) ->
    split_index(Rest, ChunkId, <<Acc/binary, Record/binary>>);
split_index(<<>>, ChunkId, _Acc) ->
    throw({truncation_failed, {chunk_not_in_fragment, ChunkId}});
split_index(Rest, ChunkId, _Acc) ->
    throw({truncation_failed, {malformed_index, ChunkId, byte_size(Rest)}}).

%% Every object under dropped entries, and the bytes of their fragments.
dropped(Entries, Io) ->
    lists:foldl(
        fun(Entry, {Refs, Bytes}) ->
            case rabbitmq_stream_s3_manifest:entry_ref(Entry) of
                #fragment_ref{size = Size} = Ref ->
                    {[Ref | Refs], Bytes + Size};
                #group_ref{} = GroupRef ->
                    Children = rabbitmq_stream_s3_manifest:entry_list(
                        io(get_group, [GroupRef], Io)
                    ),
                    {ChildRefs, ChildBytes} = dropped(Children, Io),
                    {[GroupRef | ChildRefs] ++ Refs, Bytes + ChildBytes}
            end
        end,
        {[], 0},
        Entries
    ).

io(Name, Args, Io) ->
    case apply(maps:get(Name, Io), Args) of
        {ok, Value} -> Value;
        {error, Reason} -> throw({truncation_failed, {Name, Reason}})
    end.
