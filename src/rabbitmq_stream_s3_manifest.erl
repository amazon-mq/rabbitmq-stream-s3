%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_manifest).
-moduledoc """
Functions for working with the _manifest_ data structure.

The manifest is a tree structure represented by objects in the remote tier
which tracks metadata about a stream: total size, oldest data, and pointers to
fragments (via tree-branch-like "group" objects, for large enough streams).
""".

-include_lib("stdlib/include/assert.hrl").

-include("include/rabbitmq_stream_s3.hrl").

-export_record([entry, root_meta, manifest, edit]).
-import_record(rabbitmq_stream_s3, [fragment_ref, manifest_ref, group_ref]).
-import_record(rabbitmq_stream_s3_history, [manifest_history]).

%% The root and every group object start with the same header:
%% * magic (4)
%% * version (4)
%% * first offset (8)
%% * next offset (8)
%% * first timestamp (8)
%% * first last timestamp (8)
%% * size (9)
%% = 49 bytes
-define(HEADER_SIZE, 49).

-define(ROOT_VERSION, 2).
-define(ROOT_MAGIC, "OSIR").
-define(GROUP_VERSION, 1).
-define(GROUP_MAGIC, "OSIG").
-define(KILO_GROUP_VERSION, 1).
-define(KILO_GROUP_MAGIC, "OSIK").
-define(MEGA_GROUP_VERSION, 1).
-define(MEGA_GROUP_MAGIC, "OSIM").

%% The root has the shared header, then the root's own metadata and history,
%% then the epoch history, then the entries. See `serialize_root/2'.
-define(ROOT_FLAG_PARENT, 1).
-define(ROOT_FLAG_RESET, 2).
-define(ROOT_FLAG_HISTORY, 4).

%% The fixed part of the root's metadata after the shared header:
%% * committed at (8), revision (8), flags (1), first entry (8)
%% * parent revision (8), parent epoch (8), parent uid (4)
%% * history first (8)
%% * oldest revision (8), oldest epoch (8), oldest uid (4), oldest first (8)
%% * number of resets (4)
%% = 85 bytes
-define(ROOT_META_SIZE, 85).

%% A reset in the root's history: first entry (8), revision (8), epoch (8),
%% uid (4).
-define(RESET_ENTRY_B, 28).

%% An entry of the root's epoch history: the last chunk ID the manifest holds
%% in an epoch.
-define(EPOCH_ENTRY_B, 16).

%% The kind of an entry, as stored. The kind is also the height in the tree.
-define(KIND_FRAGMENT, 0).
-define(KIND_GROUP, 1).
-define(KIND_KILO_GROUP, 2).
-define(KIND_MEGA_GROUP, 3).

%% Entries in the root and in groups share one 34-byte layout, so that an
%% entries array stays compact with thousands of fragments. For a group the
%% size is zero and the UID identifies the group object. For a fragment the
%% size is the segment data size and the UID identifies the fragment object.
-define(ENTRY_B, 34).
-define(ENTRY(Offset, FirstTs, LastTs, Kind, Size, Uid, Rest), <<
    Offset:64/unsigned,
    FirstTs:64/signed,
    LastTs:64/signed,
    Kind:8/unsigned,
    %% 40 bits can describe segment data of up to 1 TiB.
    Size:40/unsigned,
    %% 32 bits of entropy. See the uid() type.
    Uid:32/unsigned,
    Rest/binary
>>).
-define(ENTRY(Offset, FirstTs, LastTs, Kind, Size, Uid), <<
    Offset:64/unsigned,
    FirstTs:64/signed,
    LastTs:64/signed,
    Kind:8/unsigned,
    Size:40/unsigned,
    Uid:32/unsigned
>>).

%% An entry of a manifest's entries array: a fragment, or a group of entries
%% that has been rebalanced out of the level above it.
-record #entry{
    %% The first offset of the fragment or group.
    offset :: rabbitmq_stream_s3:offset(),
    first_timestamp :: osiris:timestamp(),
    last_timestamp :: osiris:timestamp(),
    kind = fragment :: rabbitmq_stream_s3:kind(),
    %% The segment data size of a fragment. Zero for a group.
    size = 0 :: non_neg_integer(),
    uid :: rabbitmq_stream_s3:uid()
}.

%% The metadata a root object records about itself, alongside the manifest.
-record #root_meta{
    %% The Khepri revision the root was committed at.
    revision = 0 :: non_neg_integer(),
    %% The system time of the commit, in milliseconds.
    committed_at = 0 :: integer(),
    %% The committed root this root replaced, if any.
    parent = undefined :: #manifest_ref{} | undefined,
    %% Whether a reset installed this root.
    reset = false :: boolean(),
    %% The offset of the root's first entry. See
    %% `rabbitmq_stream_s3_history:first_entry/1'.
    first_entry = 0 :: rabbitmq_stream_s3:offset()
}.

%% This is the root of the manifest. A newly created, empty manifest can be
%% identified by checking `#manifest.next_offset =:= 0'. Checking
%% `#manifest.total_size =:= 0' or `#manifest.entries =:= <<>>' is not
%% sufficient since the remote tier can become empty from retention.
%% (TODO: is that actually true?)
%%
%% This record also contains the optimistic concurrency information necessary
%% for the stream, i.e. `revision'.
-record #manifest{
    %% The offset of the first chunk in the first fragment in the remote
    %% tier. Used to set the first_offset counter.
    first_offset = 0 :: rabbitmq_stream_s3:offset(),
    %% The timestamp of the first chunk in the first fragment in the
    %% remote tier. Used to set the first_timestamp counter.
    first_timestamp = -1 :: osiris:timestamp(),
    %% The timestamp of the last chunk in the first fragment in the remote
    %% tier. Used by max-age retention.
    first_last_timestamp = -1 :: osiris:timestamp(),
    %% The next offset which must be uploaded to the remote tier to ensure
    %% that the log has been uploaded without any holes. This corresponds to
    %% `#fragment.next_offset' for the last fragment which has been uploaded
    %% to the remote tier.
    next_offset = 0 :: rabbitmq_stream_s3:offset(),
    %% Total size of segment data in the remote tier. This does not count
    %% headers or index data. This is the summed `#fragment.size` of
    %% all fragments in the remote tier.
    total_size = 0 :: non_neg_integer(),
    %% The last chunk ID of each epoch of the manifest's chunks, oldest epoch
    %% first, in the shape of `osiris_log:last_epoch_chunk_ids/2'. Retention
    %% does not prune it: entries below `first_offset' describe chunks that
    %% retention has removed, which lets a reader that read them check its
    %% position against the timeline.
    epochs = [] :: rabbitmq_stream_s3_manifest:epochs(),
    %% The revision the manifest was last fetched or uploaded at.
    %% This is used for an optimistic concurrency control.
    revision = 0 :: rabbitmq_stream_s3_db:revision(),
    %% The committed root the manifest was last fetched or uploaded as, or
    %% `undefined' before the first commit. A commit records it as its parent.
    ref = undefined :: #manifest_ref{} | undefined,
    %% The history of the kept roots, or `undefined' when old roots are not
    %% kept.
    history = undefined :: #manifest_history{} | undefined,
    %% The entries of the root, sorted by offset.
    entries = <<>> :: entries()
}.

%% An edit to the manifest entries array. This type generically covers
%% insertions, deletions and replacements. Edits are passed from the writer
%% to replica servers to express changes to the manifest.
%% `pos' and `len' count entries.
%% * New fragments applied: pos points to the end of the array, len is zero and
%%   the entries are appended.
%% * Rebalancing: the section at pos with length len is replaced with the new
%%   entries sub-array.
%% * Retention: entries is empty and the section at pos with length len is
%%   deleted. Pos is always zero.
-record #edit{
    first_offset :: rabbitmq_stream_s3:offset(),
    first_timestamp :: osiris:timestamp(),
    first_last_timestamp :: osiris:timestamp(),
    next_offset :: rabbitmq_stream_s3:offset() | undefined,
    %% The epoch history after the edit, or `undefined' to keep the
    %% manifest's. Only appends set it.
    epochs = undefined :: rabbitmq_stream_s3_manifest:epochs() | undefined,
    %% The history of the kept roots after the edit, or `keep' to keep the
    %% manifest's. Commits and the root reaper set it.
    history = keep :: keep | #manifest_history{} | undefined,
    %% The difference in total segment size. Adds or removes from
    %% #manifest.total_size depending on the operation.
    size = 0 :: integer(),
    entries = <<>> :: entries(),
    pos = 0 :: non_neg_integer(),
    len = 0 :: non_neg_integer()
}.

-type t() :: #manifest{}.
-type edit() :: #edit{}.
-type get_group_fun() :: rabbitmq_stream_s3_fragment_iterator:get_group_fun().
-type epochs() :: [{rabbitmq_stream_s3:epoch(), rabbitmq_stream_s3:offset()}].

-doc """
The entries of the root or of a group, sorted by offset ascending.

Use the functions of this module to build and read them.
""".
-opaque entries() :: <<_:_*(?ENTRY_B * 8)>>.

-doc "A zero-based position in an entries array.".
-type index() :: non_neg_integer().

-export_type([t/0, edit/0, epochs/0, entries/0, index/0]).

-export([
    entries/1,
    entry_list/1,
    num_entries/1,
    entry_at/2,
    first_entry/1,
    last_entry/1,
    start_index/2,
    is_empty/1,
    entry_ref/1,
    find_fragment/3,
    serialize_group/2,
    parse_group/1,
    append_edit/4,
    rebalance_candidate/2,
    rebalance_edit/3
]).

-export([
    init/0,
    new_edit/1,
    apply_edit/2,
    append_epochs/2,
    serialize_root/1,
    serialize_root/2,
    parse_root/1,
    parse_root_meta/1,
    is_well_formed/1,
    assert_well_formed/1,
    check_progress/2,
    get_group_fun/1,
    get_group_fun/2,
    get_cached_group_fun/1,
    clear_group_cache/2,
    evict_group_cache/1,
    evaluate_remote_retention/3,
    evaluate_remote_retention/4
]).

%% Public ETS table caching the first group object per stream. Keyed by
%% stream_id(), value is {#group_ref{}, entries()}. Avoids re-downloading
%% the same immutable group object on every retention evaluation cycle.
-define(FIRST_GROUPS, rabbitmq_stream_s3_manifest_first_groups).

%% What a group fetch costs a caller that is prepared to wait for it. The
%% timeout is per attempt and is spent in the pool checkout when the pool is
%% saturated, so the worst case is the two multiplied plus the sleeps between.
-define(GROUP_FETCH_TIMEOUT_MS, 5_000).
-define(GROUP_FETCH_RETRIES, 2).

-doc """
Whether a manifest that a persist commits keeps the range of the one it
replaces. A persist appends at the end and retention removes from the start,
so neither offset may go down. Only reconciliation with the leader's log may
cut the next offset or move the first offset down, and it does not commit
through a persist.
""".
-spec check_progress(t(), t()) ->
    ok | {error, {manifest_regression, map()}}.
check_progress(
    #manifest{first_offset = OldFirst, next_offset = OldNext},
    #manifest{first_offset = NewFirst, next_offset = NewNext}
) when NewFirst >= OldFirst, NewNext >= OldNext ->
    ok;
check_progress(
    #manifest{first_offset = OldFirst, next_offset = OldNext, revision = Revision},
    #manifest{first_offset = NewFirst, next_offset = NewNext}
) ->
    {error,
        {manifest_regression, #{
            revision => Revision, old => {OldFirst, OldNext}, new => {NewFirst, NewNext}
        }}}.

-doc "Create the first-group cache ETS table.".
-spec init() -> ok.
init() ->
    _ = ets:new(?FIRST_GROUPS, [named_table, public, set, {read_concurrency, true}]),
    ok.

%% ---------------------------------------------------------------------------

-doc "Creates a new blank edit from the current manifest metadata".
-spec new_edit(t()) -> edit().
new_edit(#manifest{
    first_offset = FirstOffset,
    first_timestamp = FirstTs,
    first_last_timestamp = FirstLastTs,
    next_offset = NextOffset
}) ->
    #edit{
        first_offset = FirstOffset,
        first_timestamp = FirstTs,
        first_last_timestamp = FirstLastTs,
        next_offset = NextOffset
    }.

%% ---------------------------------------------------------------------------
%% Entries

-doc "Build an entries array. The entries must be sorted by offset.".
-spec entries([#entry{}]) -> entries().
entries(Entries) when is_list(Entries) ->
    <<<<(encode_entry(E))/binary>> || E <- Entries>>.

-doc "The entries of an entries array, in order.".
-spec entry_list(entries()) -> [#entry{}].
entry_list(Entries) ->
    [decode_entry(E) || <<E:?ENTRY_B/binary>> <= Entries].

-spec num_entries(entries()) -> non_neg_integer().
num_entries(Entries) ->
    rabbitmq_stream_s3_array:len(?ENTRY_B, Entries).

-doc "The entry at a position, or `undefined` past the end.".
-spec entry_at(index(), entries()) -> #entry{} | undefined.
entry_at(Index, Entries) ->
    case rabbitmq_stream_s3_array:try_at(Index, ?ENTRY_B, Entries) of
        undefined -> undefined;
        E -> decode_entry(E)
    end.

-spec first_entry(entries()) -> #entry{} | undefined.
first_entry(Entries) ->
    entry_at(0, Entries).

-spec last_entry(entries()) -> #entry{} | undefined.
last_entry(Entries) ->
    case rabbitmq_stream_s3_array:last(?ENTRY_B, Entries) of
        undefined -> undefined;
        E -> decode_entry(E)
    end.

-doc """
The position of the last entry that starts at or below `Offset`, or zero when
every entry starts above it. This is the entry that holds the offset, if any
entry does.
""".
-spec start_index(entries(), rabbitmq_stream_s3:offset()) -> index().
start_index(Entries, Offset) ->
    case partition_point(fun(?ENTRY(O, _, _, _, _, _)) -> Offset >= O end, Entries) of
        0 -> 0;
        N -> N - 1
    end.

-doc """
Whether a manifest has no entries. This is the case for a new manifest and
for one that retention has emptied.
""".
-spec is_empty(t()) -> boolean().
is_empty(#manifest{entries = Entries}) ->
    Entries =:= <<>>.

-doc "The object an entry points to.".
-spec entry_ref(#entry{}) -> #fragment_ref{} | #group_ref{}.
entry_ref(#entry{offset = Offset, kind = fragment, size = Size, uid = Uid}) ->
    #fragment_ref{offset = Offset, uid = Uid, size = Size};
entry_ref(#entry{offset = Offset, kind = Kind, uid = Uid}) ->
    #group_ref{offset = Offset, kind = Kind, uid = Uid}.

-doc """
Find the fragment which contains the requested offset or timestamp.

This searches the entries array in logarithmic time. When the offset or
timestamp is within a group, the group is fetched with `GetGroup` and searched
recursively. The entries array must not be empty.
""".
-spec find_fragment(
    entries(),
    {offset, rabbitmq_stream_s3:offset()} | {timestamp, osiris:timestamp()},
    get_group_fun()
) -> {ok, #fragment_ref{}} | {error, {group_fetch_failed, term()}}.
find_fragment(Entries, Spec, GetGroup) ->
    Idx =
        case Spec of
            {offset, Offset} ->
                start_index(Entries, Offset);
            {timestamp, Ts} ->
                %% Strict, like the chunk-level predicate in
                %% `rabbitmq_stream_s3_log_reader'. A fragment whose last
                %% timestamp equals Ts contains the chunk at that timestamp, so
                %% it must not be skipped. Compare Osiris, which treats a
                %% segment as too old only when Ts is strictly greater than its
                %% end timestamp.
                Idx0 = partition_point(fun(?ENTRY(_, _, LTs, _, _, _)) -> Ts > LTs end, Entries),
                min(Idx0, num_entries(Entries) - 1)
        end,
    case entry_ref(entry_at(Idx, Entries)) of
        #fragment_ref{} = Ref ->
            {ok, Ref};
        #group_ref{} = GroupRef ->
            %% The group object can be missing (a retention deferred-deletion
            %% window) or briefly unfetchable (a transient S3 error surviving
            %% retries). Surface that as an error so that the caller fails the
            %% read setup cleanly.
            case GetGroup(GroupRef) of
                {ok, GroupEntries} ->
                    find_fragment(GroupEntries, Spec, GetGroup);
                {error, Reason} ->
                    {error, {group_fetch_failed, Reason}}
            end
    end.

-doc "Serialize a group object holding these entries.".
-spec serialize_group(rabbitmq_stream_s3:group_kind(), entries()) -> binary().
serialize_group(Kind, Entries) ->
    {Magic, Version} = group_magic(Kind),
    #entry{offset = FirstOffset, first_timestamp = FirstTs} = first_entry(Entries),
    <<Magic/binary, Version:32/unsigned, FirstOffset:64/unsigned, 0:64/unsigned, FirstTs:64/signed,
        0:64/signed, 0:2/unsigned, 0:70/unsigned, Entries/binary>>.

-doc "The entries of a group object.".
-spec parse_group(binary()) -> entries().
parse_group(<<Magic:4/binary, _:(?HEADER_SIZE - 4)/binary, Entries/binary>>) when
    Magic =:= <<?GROUP_MAGIC>> orelse
        Magic =:= <<?KILO_GROUP_MAGIC>> orelse
        Magic =:= <<?MEGA_GROUP_MAGIC>>
->
    0 = byte_size(Entries) rem ?ENTRY_B,
    Entries.

group_magic(group) -> {<<?GROUP_MAGIC>>, ?GROUP_VERSION};
group_magic(kilo_group) -> {<<?KILO_GROUP_MAGIC>>, ?KILO_GROUP_VERSION};
group_magic(mega_group) -> {<<?MEGA_GROUP_MAGIC>>, ?MEGA_GROUP_VERSION}.

-doc """
An edit that appends a fragment to a manifest, with the epoch history of the
fragment's chunks. The first fragment of an empty manifest sets the
manifest's first offset and timestamps.
""".
-spec append_edit(t(), #entry{}, rabbitmq_stream_s3:offset(), epochs()) -> edit().
append_edit(
    #manifest{epochs = Epochs0, entries = Entries} = Manifest,
    #entry{kind = fragment, size = Size} = Entry,
    NextOffset,
    FragmentEpochs
) ->
    Edit = (new_edit(Manifest))#edit{
        next_offset = NextOffset,
        epochs = append_epochs(Epochs0, FragmentEpochs),
        size = Size,
        entries = encode_entry(Entry),
        pos = num_entries(Entries),
        len = 0
    },
    case Entries of
        <<>> ->
            #entry{offset = FirstOffset, first_timestamp = FirstTs, last_timestamp = LastTs} =
                Entry,
            Edit#edit{
                first_offset = FirstOffset,
                first_timestamp = FirstTs,
                first_last_timestamp = LastTs
            };
        _ ->
            Edit
    end.

-doc """
The leading entries of the root to factor out into a group: the first run of
at least `Threshold` entries of one kind, and the kind of the group to create
for them. Returns `false` when the root needs no rebalancing.
""".
-spec rebalance_candidate(t(), pos_integer()) ->
    {rabbitmq_stream_s3:group_kind(), entries(), Pos :: index(), Len :: pos_integer()} | false.
rebalance_candidate(#manifest{entries = Entries}, Threshold) ->
    case leading_run(Entries, 0, Threshold) of
        false ->
            false;
        {Kind, Pos} ->
            Run = binary:part(Entries, Pos * ?ENTRY_B, Threshold * ?ENTRY_B),
            {rabbitmq_stream_s3:next_group(decode_kind(Kind)), Run, Pos, Threshold}
    end.

-doc """
The edit that replaces the entries of `rebalance_candidate/2` with an entry
for the group object `Uid` holding them.
""".
-spec rebalance_edit(t(), pos_integer(), rabbitmq_stream_s3:uid()) -> edit().
rebalance_edit(#manifest{} = Manifest, Threshold, Uid) ->
    {GroupKind, Run, Pos, Len} = rebalance_candidate(Manifest, Threshold),
    #entry{offset = FirstOffset, first_timestamp = FirstTs} = first_entry(Run),
    #entry{last_timestamp = LastTs} = last_entry(Run),
    GroupEntry = #entry{
        offset = FirstOffset,
        first_timestamp = FirstTs,
        last_timestamp = LastTs,
        kind = GroupKind,
        uid = Uid
    },
    (new_edit(Manifest))#edit{
        next_offset = undefined,
        entries = encode_entry(GroupEntry),
        pos = Pos,
        len = Len
    }.

%% The kind and position of the first run of at least `Threshold' entries of
%% one kind, starting the scan at `Pos'.
leading_run(Entries, Pos, Threshold) ->
    case rabbitmq_stream_s3_array:try_at(Pos, ?ENTRY_B, Entries) of
        undefined ->
            false;
        ?ENTRY(_, _, _, Kind, _, _) ->
            case run_length(Entries, Pos, Kind) of
                Count when Count >= Threshold -> {Kind, Pos};
                Count -> leading_run(Entries, Pos + Count, Threshold)
            end
    end.

run_length(Entries, Pos, Kind) ->
    case rabbitmq_stream_s3_array:try_at(Pos, ?ENTRY_B, Entries) of
        ?ENTRY(_, _, _, Kind, _, _) -> 1 + run_length(Entries, Pos + 1, Kind);
        _ -> 0
    end.

partition_point(Predicate, Entries) ->
    rabbitmq_stream_s3_array:partition_point(Predicate, ?ENTRY_B, Entries).

encode_entry(#entry{
    offset = Offset,
    first_timestamp = FirstTs,
    last_timestamp = LastTs,
    kind = Kind,
    size = Size,
    uid = Uid
}) ->
    K = encode_kind(Kind),
    ?ENTRY(Offset, FirstTs, LastTs, K, Size, Uid).

decode_entry(?ENTRY(Offset, FirstTs, LastTs, Kind, Size, Uid)) ->
    #entry{
        offset = Offset,
        first_timestamp = FirstTs,
        last_timestamp = LastTs,
        kind = decode_kind(Kind),
        size = Size,
        uid = Uid
    }.

encode_kind(fragment) -> ?KIND_FRAGMENT;
encode_kind(group) -> ?KIND_GROUP;
encode_kind(kilo_group) -> ?KIND_KILO_GROUP;
encode_kind(mega_group) -> ?KIND_MEGA_GROUP.

decode_kind(?KIND_FRAGMENT) -> fragment;
decode_kind(?KIND_GROUP) -> group;
decode_kind(?KIND_KILO_GROUP) -> kilo_group;
decode_kind(?KIND_MEGA_GROUP) -> mega_group.

%% ---------------------------------------------------------------------------
%% Roots

-doc #{equiv => serialize_root(Manifest, #root_meta{})}.
-spec serialize_root(t()) -> binary().
serialize_root(Manifest) ->
    serialize_root(Manifest, #root_meta{}).

-doc """
Serialize a manifest root into the binary format stored in the remote tier,
with the root's own metadata. The manifest's revision and ref are not part of
the object: the metadata records the root's revision and its parent.
""".
-spec serialize_root(t(), #root_meta{}) -> binary().
serialize_root(
    #manifest{
        first_offset = FirstOffset,
        next_offset = NextOffset,
        first_timestamp = FirstTs,
        first_last_timestamp = FirstLastTs,
        total_size = TotalSize,
        epochs = Epochs,
        history = History,
        entries = Entries
    },
    #root_meta{
        revision = Revision,
        committed_at = CommittedAt,
        parent = Parent,
        reset = Reset,
        first_entry = FirstEntry
    }
) ->
    {ParentFlag, ParentBin} =
        case Parent of
            undefined -> {0, ref_bin(#manifest_ref{epoch = 0, uid = 0})};
            #manifest_ref{} -> {?ROOT_FLAG_PARENT, ref_bin(Parent)}
        end,
    ResetFlag =
        case Reset of
            true -> ?ROOT_FLAG_RESET;
            false -> 0
        end,
    {HistoryFlag, HistoryBin} =
        case History of
            undefined ->
                {0, <<0:64, (ref_bin(#manifest_ref{epoch = 0, uid = 0}))/binary, 0:64, 0:32>>};
            #manifest_history{
                first = HFirst, oldest = Oldest, oldest_first = OldestFirst, resets = Resets
            } ->
                {?ROOT_FLAG_HISTORY, <<
                    HFirst:64/unsigned,
                    (ref_bin(Oldest))/binary,
                    OldestFirst:64/unsigned,
                    (length(Resets)):32/unsigned,
                    <<<<F:64/unsigned, (ref_bin(R))/binary>> || {F, R} <- Resets>>/binary
                >>}
        end,
    EpochsBin = <<<<E:64/unsigned, ChId:64/unsigned>> || {E, ChId} <- Epochs>>,
    <<
        ?ROOT_MAGIC,
        ?ROOT_VERSION:32/unsigned,
        FirstOffset:64/unsigned,
        NextOffset:64/unsigned,
        FirstTs:64/signed,
        FirstLastTs:64/signed,
        0:2/unsigned,
        TotalSize:70/unsigned,
        CommittedAt:64/signed,
        Revision:64/unsigned,
        (ParentFlag bor ResetFlag bor HistoryFlag):8/unsigned,
        FirstEntry:64/unsigned,
        ParentBin/binary,
        HistoryBin/binary,
        (length(Epochs)):32/unsigned,
        EpochsBin/binary,
        Entries/binary
    >>.

-spec ref_bin(#manifest_ref{}) -> <<_:160>>.
ref_bin(#manifest_ref{revision = Revision, epoch = Epoch, uid = Uid}) ->
    <<Revision:64/unsigned, Epoch:64/unsigned, Uid:32/unsigned>>.

-doc """
Parse a manifest root from its binary format. The revision and ref are not
part of the object and are left at their defaults.

Roots of other versions are not supported. A version 1 root has no epoch
history, and nothing could show which timeline its chunks are on.
""".
-spec parse_root(binary()) -> t().
parse_root(<<?ROOT_MAGIC, ?ROOT_VERSION:32/unsigned, _/binary>> = Data) ->
    {
        #manifest{} = Manifest,
        _Meta,
        <<NumEpochs:32/unsigned, EpochsBin:(NumEpochs * ?EPOCH_ENTRY_B)/binary, Entries/binary>>
    } = parse_root_header(Data),
    Manifest#manifest{
        epochs = [{E, ChId} || <<E:64/unsigned, ChId:64/unsigned>> <= EpochsBin],
        entries = Entries
    };
parse_root(<<?ROOT_MAGIC, Version:32/unsigned, _/binary>>) ->
    error({unsupported_manifest_root_version, Version}).

-doc """
Parse a root's own metadata. `Data` may be a prefix of the object: the
metadata and history come before the epoch history and the entries. Returns
`incomplete` when the prefix ends inside them.
""".
-spec parse_root_meta(binary()) -> {ok, #root_meta{}, #manifest_history{} | undefined} | incomplete.
parse_root_meta(<<?ROOT_MAGIC, ?ROOT_VERSION:32/unsigned, _/binary>> = Data) ->
    try parse_root_header(Data) of
        {#manifest{history = History}, Meta, _Rest} -> {ok, Meta, History}
    catch
        error:function_clause -> incomplete
    end;
parse_root_meta(<<?ROOT_MAGIC, Version:32/unsigned, _/binary>>) ->
    error({unsupported_manifest_root_version, Version}).

parse_root_header(<<
    ?ROOT_MAGIC,
    ?ROOT_VERSION:32/unsigned,
    FirstOffset:64/unsigned,
    NextOffset:64/unsigned,
    FirstTs:64/signed,
    FirstLastTs:64/signed,
    0:2/unsigned,
    TotalSize:70/unsigned,
    CommittedAt:64/signed,
    Revision:64/unsigned,
    Flags:8/unsigned,
    FirstEntry:64/unsigned,
    ParentBin:20/binary,
    HFirst:64/unsigned,
    OldestBin:20/binary,
    OldestFirst:64/unsigned,
    NumResets:32/unsigned,
    ResetsBin:(NumResets * ?RESET_ENTRY_B)/binary,
    Rest/binary
>>) ->
    Parent =
        case Flags band ?ROOT_FLAG_PARENT of
            0 -> undefined;
            _ -> parse_ref(ParentBin)
        end,
    History =
        case Flags band ?ROOT_FLAG_HISTORY of
            0 ->
                undefined;
            _ ->
                #manifest_history{
                    first = HFirst,
                    oldest = parse_ref(OldestBin),
                    oldest_first = OldestFirst,
                    resets = [
                        {F, parse_ref(R)}
                     || <<F:64/unsigned, R:20/binary>> <= ResetsBin
                    ]
                }
        end,
    Manifest = #manifest{
        first_offset = FirstOffset,
        next_offset = NextOffset,
        first_timestamp = FirstTs,
        first_last_timestamp = FirstLastTs,
        total_size = TotalSize,
        history = History
    },
    Meta = #root_meta{
        revision = Revision,
        committed_at = CommittedAt,
        parent = Parent,
        reset = Flags band ?ROOT_FLAG_RESET =/= 0,
        first_entry = FirstEntry
    },
    {Manifest, Meta, Rest}.

parse_ref(<<Revision:64/unsigned, Epoch:64/unsigned, Uid:32/unsigned>>) ->
    #manifest_ref{revision = Revision, epoch = Epoch, uid = Uid}.

-doc """
Extend an epoch history with the epoch history of chunks that follow it, such
as the chunks of a fragment being appended. The first epoch of `New` may
continue the last epoch of `Epochs`, in which case its last chunk ID advances.
Raises if `New` does not follow `Epochs`: an epoch below the last one, or a
chunk ID at or below the last one.
""".
-spec append_epochs(epochs(), epochs()) -> epochs().
append_epochs(Epochs, []) ->
    Epochs;
append_epochs([], New) ->
    New;
append_epochs(Epochs, [{E, ChId} | _] = New) ->
    {LastE, LastChId} = lists:last(Epochs),
    ?assert(E >= LastE),
    ?assert(ChId > LastChId),
    case E of
        LastE -> lists:droplast(Epochs) ++ New;
        _ -> Epochs ++ New
    end.

-doc """
Apply an edit to a manifest.

The edit type describes a few kinds of modifications to a manifest:

* Appends from new fragments being uploaded.
* Updates to first_offset / first_timestamp / etc from evaluating retention
  when the retention affected a group object. (The group object is not
  modified, just the top-level metadata in the manifest.)
* Truncation from fragments being deleted by retention from the beginning of
  the manifest's array.

Appends carry the epoch history that includes the new fragment. Other edits
keep the manifest's.
""".
-spec apply_edit(edit(), t()) -> t().
apply_edit(
    #edit{
        first_offset = FirstOffset,
        first_timestamp = FirstTs,
        first_last_timestamp = FirstLastTs,
        next_offset = EditNextOffset,
        epochs = EditEpochs,
        history = EditHistory,
        size = Size,
        entries = EditEntries,
        pos = Pos,
        len = Len
    },
    #manifest{
        next_offset = ManifestNextOffset,
        epochs = ManifestEpochs,
        history = ManifestHistory,
        total_size = TotalSize0,
        entries = Entries0
    } = Manifest0
) ->
    Size0 = num_entries(Entries0),
    %% apply_edit/2 is a trust boundary: on a replica it applies edits that
    %% arrived over the network, and on the writer it applies edits the core
    %% built. The branches below are not self-validating, so a malformed or
    %% stale edit could splice at the wrong position and silently corrupt the
    %% ordered entries array (the shape behind the #206/replica-divergence
    %% bugs). Assert the structural invariants up front and fail loudly
    %% instead: the replica caller (rabbitmq_stream_s3_manifest_replica)
    %% catches this and forces a full resync rather than serving a corrupt
    %% manifest, and on the writer it surfaces a bug rather than persisting
    %% corruption. The position and length must be within the array.
    assert_edit_well_formed(Pos, Len, Size0),
    Entries =
        case {Len, EditEntries} of
            %% Metadata-only edit (e.g. retention adjusting a group's leading
            %% offsets): the entries array does not change.
            {0, <<>>} ->
                Entries0;
            %% Append. The new entries must land exactly at the end. A stale or
            %% duplicate append (this replica already applied it, so its array
            %% is longer) has Pos < Size0 and is rejected here - which is what
            %% turns the silent double-apply corruption into a caught
            %% inconsistency that triggers a resync.
            {0, _} ->
                ?assertEqual(Size0, Pos),
                <<Entries0/binary, EditEntries/binary>>;
            %% Pure deletion (truncate). We only truncate from the beginning;
            %% no hole punching.
            {_, <<>>} ->
                ?assertEqual(0, Pos),
                rabbitmq_stream_s3_array:slice(Len, ?ENTRY_B, Entries0);
            %% Replacement (rebalancing): replace [Pos, Pos + Len) with the new
            %% sub-array.
            {_, _} ->
                <<
                    (binary:part(Entries0, 0, Pos * ?ENTRY_B))/binary,
                    EditEntries/binary,
                    (rabbitmq_stream_s3_array:slice(Pos + Len, ?ENTRY_B, Entries0))/binary
                >>
        end,
    NextOffset =
        case EditNextOffset of
            undefined ->
                ManifestNextOffset;
            _ when is_integer(EditNextOffset) ->
                EditNextOffset
        end,
    Epochs =
        case EditEpochs of
            undefined -> ManifestEpochs;
            _ when is_list(EditEpochs) -> EditEpochs
        end,
    History =
        case EditHistory of
            keep -> ManifestHistory;
            _ -> EditHistory
        end,
    TotalSize = TotalSize0 + Size,
    %% total_size is non-negative and serialised as a u70. A duplicate or
    %% mis-applied retention edit (whose size delta is negative) would drive it
    %% below zero; reject that here rather than let it crash serialisation on
    %% the writer or poison max-bytes retention / metrics on a replica.
    ?assert(TotalSize >= 0),
    Manifest = Manifest0#manifest{
        first_offset = FirstOffset,
        first_timestamp = FirstTs,
        first_last_timestamp = FirstLastTs,
        next_offset = NextOffset,
        total_size = TotalSize,
        epochs = Epochs,
        history = History,
        entries = Entries
    },
    %% Validate the post-state, not just the edit shape: a well-shaped but
    %% wrong edit (stale, mis-positioned, wrong size delta) can still produce a
    %% structurally invalid manifest. Failing here keeps corruption from being
    %% persisted (writer) or served (replica; the caller catches it and
    %% resyncs).
    assert_well_formed(Manifest),
    Manifest.

%% Structural invariants common to every edit shape: the position and length
%% into the entries array are non-negative and within the array. A violation
%% means the edit does not match this manifest (a gap, a diverged replica, or a
%% malformed edit) and is raised so the caller can recover.
-spec assert_edit_well_formed(non_neg_integer(), non_neg_integer(), non_neg_integer()) -> ok.
assert_edit_well_formed(Pos, Len, Size0) ->
    ?assert(Pos >= 0 andalso Len >= 0),
    ?assert(Pos + Len =< Size0),
    ok.

-doc """
Value-level well-formedness predicate over a manifest. Decides, from the value
alone (no S3 access), the structural invariants that hold for any committed
manifest:

- `0 =< first_offset =< next_offset` and `total_size >= 0` (bounds);
- coverage is empty iff `first_offset == next_offset` (no entries);
- root entries are in strictly increasing offset order (ordering);
- the first entry starts at or before `first_offset` (no gap below the floor:
  it is `==` for a flat manifest and `=<` after intra-group retention, which
  advances `first_offset` inside the leading group entry);
- the last entry starts strictly below `next_offset`;
- for a flat manifest (no group entries) only, `total_size` equals the sum of
  the entry sizes. The check is skipped when a group entry is present: a group
  entry carries size 0 while `total_size` still counts its underlying fragment
  bytes, so verifying accounting would require fetching the group objects;
- the epoch history is strictly increasing in both epoch and chunk ID and its
  chunk IDs are below `next_offset`. When the manifest holds chunks, its last
  chunk ID is at or above `first_offset` and the offset of the last entry,
  which holds that chunk. An empty history is accepted. Retention does not
  prune the history, so entries below `first_offset` describe chunks that
  retention has removed.

Durability-in-S3 and the temporal invariants (`next_offset`/`first_offset`
monotonicity across steps) are not value-level and are not checked here. See
docs/invariants.md (Durability: Coverage, Accounting; Manifest structure:
Ordering).
""".
-spec is_well_formed(t()) -> boolean().
is_well_formed(#manifest{
    first_offset = F, next_offset = N, total_size = TS, epochs = Epochs, entries = Entries
}) ->
    is_integer(F) andalso is_integer(N) andalso is_integer(TS) andalso
        F >= 0 andalso F =< N andalso TS >= 0 andalso
        entries_well_formed(F, N, TS, Entries) andalso
        epochs_well_formed(F, N, Epochs, Entries).

epochs_well_formed(_F, _N, [], _Entries) ->
    true;
epochs_well_formed(_F, N, Epochs, <<>>) ->
    %% The manifest holds no chunk: the history describes removed chunks.
    {_, LastChId} = lists:last(Epochs),
    epochs_ordered(Epochs) andalso LastChId < N;
epochs_well_formed(F, N, Epochs, Entries) ->
    {_, LastChId} = lists:last(Epochs),
    <<_:(byte_size(Entries) - ?ENTRY_B)/binary, LastEntryOffset:64/unsigned, _/binary>> = Entries,
    epochs_ordered(Epochs) andalso
        LastChId >= F andalso
        LastChId < N andalso
        LastChId >= LastEntryOffset.

epochs_ordered([{E1, ChId1} | [{E2, ChId2} | _] = Rest]) ->
    E1 < E2 andalso ChId1 < ChId2 andalso epochs_ordered(Rest);
epochs_ordered(_) ->
    true.

entries_well_formed(F, N, _TS, <<>>) ->
    %% No entries: coverage [f, n) is empty, so f must equal n.
    F =:= N;
entries_well_formed(F, N, TS, Entries) ->
    #{first := First, last := Last, sum := Sum, has_group := HasGroup, ordered := Ordered} =
        rabbitmq_stream_s3_array:fold(fun wf_fold/2, init_wf_acc(), ?ENTRY_B, Entries),
    Ordered andalso
        First =< F andalso
        Last < N andalso
        (HasGroup orelse Sum =:= TS).

init_wf_acc() ->
    #{
        first => undefined,
        prev => undefined,
        last => undefined,
        sum => 0,
        has_group => false,
        ordered => true
    }.

wf_fold(
    ?ENTRY(Offset, _FirstTs, _LastTs, Kind, Size, _Uid),
    #{prev := Prev, sum := Sum, has_group := HasGroup, ordered := Ordered} = Acc
) ->
    Acc#{
        first :=
            case maps:get(first, Acc) of
                undefined -> Offset;
                F0 -> F0
            end,
        prev := Offset,
        last := Offset,
        sum := Sum + Size,
        has_group := HasGroup orelse Kind =/= ?KIND_FRAGMENT,
        ordered := Ordered andalso (Prev =:= undefined orelse Offset > Prev)
    }.

-doc """
Assert a manifest is well-formed, raising `{manifest_not_well_formed, Summary}`
with a compact summary otherwise. The runtime guard at the manifest mutation
boundary (apply_edit/2): a malformed result is a bug (a mis-applied or stale
edit), and failing here turns silent corruption into a caught error rather than
persisting it (writer) or serving it (replica, whose caller resyncs).
""".
-spec assert_well_formed(t()) -> ok.
assert_well_formed(#manifest{} = M) ->
    case is_well_formed(M) of
        true ->
            ok;
        false ->
            erlang:error({manifest_not_well_formed, wf_summary(M)})
    end.

wf_summary(#manifest{
    first_offset = F, next_offset = N, total_size = TS, epochs = Epochs, entries = Entries
}) ->
    #{
        first_offset => F,
        next_offset => N,
        total_size => TS,
        epochs => Epochs,
        num_entries => num_entries(Entries)
    }.

-doc """
Returns a function that downloads group objects from S3 and returns their
entries array. Used by the fragment iterator and offset resolution.
Always downloads fresh from S3.
""".
-spec get_group_fun(stream_id()) -> rabbitmq_stream_s3_fragment_iterator:get_group_fun().
get_group_fun(StreamId) ->
    get_group_fun(StreamId, #{}).

-doc """
`get_group_fun/1` with the cost of a failed fetch under the caller's control.

`timeout` is the per-attempt request timeout, which for a saturated pool is how
long the checkout waits before reporting `pool_busy`, and `retries` is how many
further attempts to make. The defaults suit a caller for which the fetch is the
work: wait, and try again, because there is nothing else to do with the time.

A caller that is probing rather than fetching wants the opposite. The remote
reader's look-ahead runs inside the reader process with a consumer's read
deadline going, so a descent that blocks is a reader that is not serving. It
asks for one short attempt and retries on its own clock instead.
""".
-spec get_group_fun(stream_id(), #{timeout => timeout(), retries => non_neg_integer()}) ->
    rabbitmq_stream_s3_fragment_iterator:get_group_fun().
get_group_fun(StreamId, Opts) when is_map(Opts) ->
    Timeout = maps:get(timeout, Opts, ?GROUP_FETCH_TIMEOUT_MS),
    Retries = maps:get(retries, Opts, ?GROUP_FETCH_RETRIES),
    fun(#group_ref{} = GroupRef) ->
        fetch_group(StreamId, GroupRef, Timeout, Retries)
    end.

-doc """
Like `get_group_fun/1` but caches the first plain group per stream in ETS.
Retention evaluates the same first group repeatedly, so caching avoids
redundant S3 round-trips. The cached entry is invalidated when the group
is deleted.
""".
-spec get_cached_group_fun(stream_id()) -> rabbitmq_stream_s3_fragment_iterator:get_group_fun().
get_cached_group_fun(StreamId) ->
    fun(#group_ref{} = GroupRef) ->
        case get_group_cached(StreamId, GroupRef) of
            {ok, _} = Hit ->
                Hit;
            miss ->
                case fetch_group(StreamId, GroupRef) of
                    {ok, Entries} = Ok ->
                        maybe_cache_group(StreamId, GroupRef, Entries),
                        Ok;
                    {error, _} = Err ->
                        Err
                end
        end
    end.

fetch_group(StreamId, #group_ref{} = GroupRef) ->
    fetch_group(StreamId, GroupRef, ?GROUP_FETCH_TIMEOUT_MS, ?GROUP_FETCH_RETRIES).

fetch_group(StreamId, #group_ref{} = GroupRef, Timeout, Retries) ->
    Key = rabbitmq_stream_s3:group_key(StreamId, GroupRef),
    case rabbitmq_stream_s3_api:get(Key, #{timeout => Timeout}) of
        {ok, Data} ->
            {ok, parse_group(Data)};
        {error, not_found} = Err ->
            Err;
        {error, _} = Err when Retries =< 0 ->
            Err;
        {error, _} ->
            timer:sleep(100),
            fetch_group(StreamId, GroupRef, Timeout, Retries - 1)
    end.

-doc """
Clear the cached first group for a stream. Called when retention deletes
a group object.
""".
-spec clear_group_cache(stream_id(), #group_ref{}) -> ok.
clear_group_cache(StreamId, #group_ref{} = GroupRef) ->
    try
        true = ets:match_delete(?FIRST_GROUPS, {StreamId, {GroupRef, '_'}}),
        ok
    catch
        error:badarg -> ok
    end.

-doc "Remove any cached group for a stream. Called on stream termination.".
-spec evict_group_cache(stream_id()) -> ok.
evict_group_cache(StreamId) ->
    try
        true = ets:delete(?FIRST_GROUPS, StreamId),
        ok
    catch
        error:badarg -> ok
    end.

%% Cache only plain groups (not kilo/mega). The first group is the hot path
%% for retention and is immutable once written.
maybe_cache_group(StreamId, #group_ref{kind = group} = GroupRef, Entries) ->
    try
        true = ets:insert(?FIRST_GROUPS, {StreamId, {GroupRef, Entries}}),
        ok
    catch
        error:badarg -> ok
    end;
maybe_cache_group(_, _, _) ->
    ok.

get_group_cached(StreamId, #group_ref{kind = group} = GroupRef) ->
    try ets:lookup(?FIRST_GROUPS, StreamId) of
        [{_, {GroupRef, Entries}}] -> {ok, Entries};
        _ -> miss
    catch
        error:badarg -> miss
    end;
get_group_cached(_, _) ->
    miss.

-doc """
Evaluate remote tier retention against the manifest.

Returns `unchanged` if no entries need to be removed, or
`{edit(), [#fragment_ref{} | #group_ref{}]}` with the edit to apply and the
references to delete from S3.

Evaluates fragment entries at the head of the root. If the root starts with
a group entry, downloads the group object via GetGroupFun and evaluates
retention against the fragments within. Fragments inside the group are
deleted individually. When all fragments in a group are expired, the group
entry is removed from the root and the group object is deleted.
""".
-spec evaluate_remote_retention(t(), [osiris:retention_spec()], integer()) ->
    unchanged | {edit(), [#fragment_ref{} | #group_ref{}]}.
evaluate_remote_retention(Manifest, Specs, Now) ->
    evaluate_remote_retention(Manifest, Specs, Now, undefined).

-spec evaluate_remote_retention(
    t(), [osiris:retention_spec()], integer(), get_group_fun() | undefined
) ->
    unchanged | {edit(), [#fragment_ref{} | #group_ref{}]}.
evaluate_remote_retention(#manifest{entries = <<>>}, _Specs, _Now, _GetGroupFun) ->
    unchanged;
evaluate_remote_retention(#manifest{}, [], _Now, _GetGroupFun) ->
    unchanged;
evaluate_remote_retention(#manifest{} = Manifest, Specs, Now, GetGroupFun) ->
    case eval_retention_specs(Manifest, Specs, Now) of
        0 ->
            %% No leading fragments to remove. Check if the first entry is a group.
            maybe_eval_group_retention(Manifest, Specs, Now, GetGroupFun);
        NumEntries ->
            build_retention_result(Manifest, NumEntries)
    end.

%% Returns the number of leading fragment entries to remove.
eval_retention_specs(Manifest, Specs, Now) ->
    lists:foldl(
        fun(Spec, Acc) ->
            max(Acc, entries_to_remove(Manifest, Spec, Now))
        end,
        0,
        Specs
    ).

entries_to_remove(
    #manifest{total_size = TotalSize, entries = Entries}, {max_bytes, MaxBytes}, _Now
) ->
    remove_for_max_bytes(Entries, TotalSize, MaxBytes, 0);
entries_to_remove(#manifest{entries = Entries}, {max_age, MaxAgeMs}, Now) ->
    Cutoff = Now - MaxAgeMs,
    remove_for_max_age(Entries, Cutoff, 0);
entries_to_remove(_, _, _) ->
    0.

remove_for_max_bytes(_Entries, TotalSize, MaxBytes, N) when TotalSize =< MaxBytes ->
    N;
remove_for_max_bytes(<<>>, _TotalSize, _MaxBytes, N) ->
    N;
remove_for_max_bytes(Entries, TotalSize, MaxBytes, N) ->
    <<_Offset:64, _FirstTs:64, _LastTs:64, Kind:8, Size:40, _Uid:32, Rest/binary>> = Entries,
    case Kind of
        ?KIND_FRAGMENT ->
            remove_for_max_bytes(Rest, TotalSize - Size, MaxBytes, N + 1);
        _ ->
            %% Hit a group entry. Stop here (group retention handles it).
            N
    end.

remove_for_max_age(<<>>, _Cutoff, N) ->
    N;
remove_for_max_age(Entries, Cutoff, N) ->
    <<_Offset:64, _FirstTs:64/signed, LastTs:64/signed, Kind:8, _Size:40, _Uid:32, Rest/binary>> =
        Entries,
    case Kind of
        ?KIND_FRAGMENT when LastTs < Cutoff ->
            remove_for_max_age(Rest, Cutoff, N + 1);
        _ ->
            N
    end.

build_retention_result(#manifest{entries = Entries} = Manifest, NumEntries) ->
    {Removed, Remaining} = split_binary(Entries, NumEntries * ?ENTRY_B),
    %% Collect fragment refs for deletion.
    Refs = collect_fragment_refs(Removed, []),
    %% Compute the size delta.
    SizeDelta = lists:foldl(fun(#fragment_ref{size = S}, Acc) -> Acc - S end, 0, Refs),
    %% Determine new first_offset and timestamps from the remaining entries.
    {NewFirstOffset, NewFirstTs, NewFirstLastTs} =
        case Remaining of
            <<>> ->
                {Manifest#manifest.next_offset, -1, -1};
            ?ENTRY(Offset, FirstTs, LastTs, _, _, _, _) ->
                {Offset, FirstTs, LastTs}
        end,
    Edit = #edit{
        first_offset = NewFirstOffset,
        first_timestamp = NewFirstTs,
        first_last_timestamp = NewFirstLastTs,
        next_offset = undefined,
        size = SizeDelta,
        entries = <<>>,
        pos = 0,
        len = NumEntries
    },
    {Edit, Refs}.

%% Evaluate retention when the oldest root entry is a group of any kind.
maybe_eval_group_retention(_Manifest, _Specs, _Now, undefined) ->
    unchanged;
maybe_eval_group_retention(#manifest{entries = Entries} = Manifest, Specs, Now, GetGroupFun) ->
    case Entries of
        <<_:64, _:64/signed, _:64/signed, Kind:8/unsigned, _:40, _:32, _/binary>> when
            Kind =/= ?KIND_FRAGMENT
        ->
            group_retention_result(Manifest, Specs, Now, GetGroupFun);
        _ ->
            unchanged
    end.

%% Retention over a manifest whose oldest root entry is a group. The manifest
%% tree may be several levels deep (group, kilo-group, mega-group), so this
%% recurses to fragment granularity.
%%
%% The computation is in two phases. First it finds the new first_offset f': the
%% offset of the oldest fragment that survives the policy, found by descending
%% the tree. Then it deletes exactly the objects whose offset interval lies in
%% [f, f') -- the fragments below f' and every group object all of whose
%% descendants are below f' -- and splices out the leading root entries that are
%% wholly consumed. Objects below the current first_offset were removed by an
%% earlier cycle and are skipped, which keeps retention idempotent at every
%% level. Group objects are immutable and are never rewritten.
group_retention_result(
    #manifest{entries = Entries, first_offset = Lo, next_offset = N, total_size = TotalSize},
    Specs,
    Now,
    Get
) ->
    try new_first_offset(Lo, N, Entries, Specs, Now, TotalSize, Get) of
        unchanged ->
            unchanged;
        {Hi, NewFirstTs, NewFirstLastTs} ->
            case collect_deletions(Entries, Lo, Hi, Get) of
                {[], _, _} ->
                    unchanged;
                {Refs, Bytes, _} ->
                    NumWhole = count_whole_root(Entries, Hi, Get, 0),
                    Edit = #edit{
                        first_offset = Hi,
                        first_timestamp = NewFirstTs,
                        first_last_timestamp = NewFirstLastTs,
                        next_offset = undefined,
                        size = -Bytes,
                        entries = <<>>,
                        pos = 0,
                        len = NumWhole
                    },
                    {Edit, Refs}
            end
    catch
        throw:group_fetch_failed ->
            unchanged
    end.

%% Fetch a group object's child entries, aborting retention on a fetch error.
get_children(Get, GroupRef) ->
    case Get(GroupRef) of
        {ok, Children} -> Children;
        {error, _} -> throw(group_fetch_failed)
    end.

%% The new first_offset: the largest f' any policy in Specs requires, with the
%% timestamps of the fragment that becomes the new first. Returns unchanged when
%% no policy removes anything.
new_first_offset(Lo, N, Entries, Specs, Now, TotalSize, Get) ->
    Best = lists:foldl(
        fun(Spec, {BestHi, _, _} = Acc) ->
            {Hi, _, _} = Cand = spec_boundary(Lo, N, Entries, Spec, Now, TotalSize, Get),
            case Hi > BestHi of
                true -> Cand;
                false -> Acc
            end
        end,
        {Lo, -1, -1},
        Specs
    ),
    case Best of
        {Lo, _, _} -> unchanged;
        _ -> Best
    end.

%% The new first_offset a single policy requires, as {Offset, FirstTs, LastTs}.
%% A boundary equal to Lo means the policy removes nothing.
spec_boundary(Lo, N, Entries, {max_age, MaxAgeMs}, Now, _TotalSize, Get) ->
    Cutoff = Now - MaxAgeMs,
    case boundary_age(Entries, Lo, Cutoff, Get) of
        all -> {N, -1, -1};
        {_, _, _} = B -> B
    end;
spec_boundary(Lo, N, Entries, {max_bytes, MaxBytes}, _Now, TotalSize, Get) ->
    case TotalSize - MaxBytes of
        ToRemove when ToRemove > 0 ->
            case boundary_bytes(Entries, Lo, ToRemove, Get) of
                {all, _} -> {N, -1, -1};
                {boundary, Off, FTs, LTs} -> {Off, FTs, LTs}
            end;
        _ ->
            {Lo, -1, -1}
    end;
spec_boundary(Lo, _N, _Entries, _Spec, _Now, _TotalSize, _Get) ->
    {Lo, -1, -1}.

%% The oldest fragment at or after Lo whose last timestamp is at or after the
%% cutoff -- i.e. the oldest survivor. `all` if every fragment is expired.
%% Timestamps are monotonic across fragments, so the expired prefix is
%% contiguous and a group whose last timestamp predates the cutoff is wholly
%% expired and can be skipped without descending.
boundary_age(<<>>, _Lo, _Cutoff, _Get) ->
    all;
boundary_age(
    <<Offset:64/unsigned, FTs:64/signed, LTs:64/signed, Kind:8/unsigned, _:40, Uid:32/unsigned,
        Rest/binary>>,
    Lo,
    Cutoff,
    Get
) ->
    case Kind of
        ?KIND_FRAGMENT when Offset >= Lo andalso LTs >= Cutoff ->
            {Offset, FTs, LTs};
        ?KIND_FRAGMENT ->
            boundary_age(Rest, Lo, Cutoff, Get);
        _ when LTs < Cutoff ->
            boundary_age(Rest, Lo, Cutoff, Get);
        _ ->
            Children = get_children(Get, #group_ref{
                offset = Offset, kind = decode_kind(Kind), uid = Uid
            }),
            case boundary_age(Children, Lo, Cutoff, Get) of
                all -> boundary_age(Rest, Lo, Cutoff, Get);
                Found -> Found
            end
    end.

%% The fragment at which the oldest ToRemove bytes have been removed (removing
%% whole fragments oldest-first), as {boundary, Offset, FirstTs, LastTs}, or
%% {all, RemainingToRemove} if every fragment is removed. Group entries carry no
%% size, so groups are descended to reach their fragments.
boundary_bytes(<<>>, _Lo, ToRemove, _Get) ->
    {all, ToRemove};
boundary_bytes(
    <<Offset:64/unsigned, FTs:64/signed, LTs:64/signed, Kind:8/unsigned, Size:40/unsigned,
        Uid:32/unsigned, Rest/binary>>,
    Lo,
    ToRemove,
    Get
) ->
    case Kind of
        ?KIND_FRAGMENT when Offset < Lo ->
            boundary_bytes(Rest, Lo, ToRemove, Get);
        ?KIND_FRAGMENT when ToRemove =< 0 ->
            {boundary, Offset, FTs, LTs};
        ?KIND_FRAGMENT ->
            boundary_bytes(Rest, Lo, ToRemove - Size, Get);
        _ ->
            Children = get_children(Get, #group_ref{
                offset = Offset, kind = decode_kind(Kind), uid = Uid
            }),
            case boundary_bytes(Children, Lo, ToRemove, Get) of
                {boundary, _, _, _} = B -> B;
                {all, ToRemove1} -> boundary_bytes(Rest, Lo, ToRemove1, Get)
            end
    end.

%% Collect the objects to delete -- fragments in [Lo, Hi) and groups all of
%% whose descendants are below Hi -- with the total fragment bytes removed.
%% Returns {Refs, Bytes, AllConsumed}; AllConsumed is true when every entry of
%% this node lies below Hi. Fragments below Lo were deleted by an earlier cycle
%% and are skipped; a group with no newly-deleted children is likewise already
%% gone and its object is not re-deleted.
collect_deletions(<<>>, _Lo, _Hi, _Get) ->
    {[], 0, true};
collect_deletions(
    <<Offset:64/unsigned, _:64/signed, _:64/signed, Kind:8/unsigned, Size:40/unsigned,
        Uid:32/unsigned, Rest/binary>>,
    Lo,
    Hi,
    Get
) ->
    case Offset >= Hi of
        true ->
            {[], 0, false};
        false ->
            case Kind of
                ?KIND_FRAGMENT when Offset >= Lo ->
                    {RRefs, RBytes, RAll} = collect_deletions(Rest, Lo, Hi, Get),
                    Ref = #fragment_ref{offset = Offset, uid = Uid, size = Size},
                    {[Ref | RRefs], Size + RBytes, RAll};
                ?KIND_FRAGMENT ->
                    collect_deletions(Rest, Lo, Hi, Get);
                _ ->
                    GroupRef = #group_ref{offset = Offset, kind = decode_kind(Kind), uid = Uid},
                    Children = get_children(Get, GroupRef),
                    {CRefs, CBytes, CAll} = collect_deletions(Children, Lo, Hi, Get),
                    {RRefs, RBytes, RAll} = collect_deletions(Rest, Lo, Hi, Get),
                    case CAll of
                        true ->
                            GroupDel =
                                case CRefs of
                                    [] -> [];
                                    _ -> [GroupRef]
                                end,
                            {GroupDel ++ CRefs ++ RRefs, CBytes + RBytes, RAll};
                        false ->
                            {CRefs ++ RRefs, CBytes + RBytes, false}
                    end
            end
    end.

%% Number of leading root entries lying wholly below Hi, which are spliced out
%% of the root array. A group is wholly consumed when it has no descendant at or
%% beyond Hi.
count_whole_root(<<>>, _Hi, _Get, N) ->
    N;
count_whole_root(
    <<Offset:64/unsigned, _:64/signed, _:64/signed, Kind:8/unsigned, _:40, Uid:32/unsigned,
        Rest/binary>>,
    Hi,
    Get,
    N
) ->
    case Offset >= Hi of
        true ->
            N;
        false ->
            case Kind of
                ?KIND_FRAGMENT ->
                    count_whole_root(Rest, Hi, Get, N + 1);
                _ ->
                    Children = get_children(Get, #group_ref{
                        offset = Offset, kind = decode_kind(Kind), uid = Uid
                    }),
                    case has_offset_ge(Children, Hi, Get) of
                        true -> N;
                        false -> count_whole_root(Rest, Hi, Get, N + 1)
                    end
            end
    end.

%% Whether any fragment at or beyond Hi exists within these entries.
has_offset_ge(<<>>, _Hi, _Get) ->
    false;
has_offset_ge(
    <<Offset:64/unsigned, _:64/signed, _:64/signed, Kind:8/unsigned, _:40, Uid:32/unsigned,
        Rest/binary>>,
    Hi,
    Get
) ->
    case Offset >= Hi of
        true ->
            true;
        false ->
            case Kind of
                ?KIND_FRAGMENT ->
                    has_offset_ge(Rest, Hi, Get);
                _ ->
                    Children = get_children(Get, #group_ref{
                        offset = Offset, kind = decode_kind(Kind), uid = Uid
                    }),
                    has_offset_ge(Children, Hi, Get) orelse has_offset_ge(Rest, Hi, Get)
            end
    end.

collect_fragment_refs(<<>>, Acc) ->
    lists:reverse(Acc);
collect_fragment_refs(Entries, Acc) ->
    <<Offset:64/unsigned, _FirstTs:64/signed, _LastTs:64/signed, ?KIND_FRAGMENT:8/unsigned,
        Size:40/unsigned, Uid:32/unsigned, Rest/binary>> = Entries,
    Ref = #fragment_ref{offset = Offset, uid = Uid, size = Size},
    collect_fragment_refs(Rest, [Ref | Acc]).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

frag(O, Sz) ->
    FTs = O * 10,
    LTs = FTs + 9,
    Uid = O + 1,
    ?ENTRY(O, FTs, LTs, ?KIND_FRAGMENT, Sz, Uid).
grp(O, Sz) ->
    FTs = O * 10,
    LTs = FTs + 9,
    Uid = O + 1,
    ?ENTRY(O, FTs, LTs, ?KIND_GROUP, Sz, Uid).

%% An empty manifest is well-formed iff first_offset == next_offset.
is_well_formed_empty_test() ->
    ?assert(
        is_well_formed(#manifest{first_offset = 7, next_offset = 7, total_size = 0, entries = <<>>})
    ),
    ?assertNot(
        is_well_formed(#manifest{first_offset = 0, next_offset = 5, total_size = 0, entries = <<>>})
    ).

%% A flat manifest: ordered offsets, first == f, last < n, total_size == sum.
is_well_formed_flat_test() ->
    Entries = <<(frag(0, 100))/binary, (frag(10, 200))/binary>>,
    Good = #manifest{first_offset = 0, next_offset = 20, total_size = 300, entries = Entries},
    ?assert(is_well_formed(Good)),
    %% Accounting drift (total_size != sum of flat entry sizes).
    ?assertNot(is_well_formed(Good#manifest{total_size = 999})),
    %% first_offset > next_offset.
    ?assertNot(is_well_formed(Good#manifest{first_offset = 25, next_offset = 24})),
    %% Last entry offset (10) is not strictly below next_offset.
    ?assertNot(is_well_formed(Good#manifest{next_offset = 10, total_size = 300})).

%% Offsets must be strictly increasing.
is_well_formed_unordered_test() ->
    Entries = <<(frag(10, 100))/binary, (frag(0, 100))/binary>>,
    ?assertNot(
        is_well_formed(#manifest{
            first_offset = 0, next_offset = 30, total_size = 200, entries = Entries
        })
    ).

%% No gap below the floor: the first entry must start at or before first_offset.
is_well_formed_gap_below_floor_test() ->
    Entries = <<(frag(10, 100))/binary, (frag(20, 100))/binary>>,
    ?assertNot(
        is_well_formed(#manifest{
            first_offset = 0, next_offset = 30, total_size = 200, entries = Entries
        })
    ).

%% A group-led manifest: accounting is skipped (group hides bytes), and
%% first_offset may sit inside the leading group (intra-group retention).
is_well_formed_group_led_test() ->
    Entries = <<(grp(0, 0))/binary, (frag(100, 200))/binary>>,
    %% total_size intentionally not equal to the visible entry sizes; skipped.
    M = #manifest{first_offset = 50, next_offset = 200, total_size = 999, entries = Entries},
    ?assert(is_well_formed(M)),
    ?assert(is_well_formed(M#manifest{first_offset = 0})),
    %% Still rejects an out-of-order group-led manifest.
    Bad = <<(grp(100, 0))/binary, (frag(0, 200))/binary>>,
    ?assertNot(
        is_well_formed(#manifest{
            first_offset = 100, next_offset = 200, total_size = 999, entries = Bad
        })
    ).

assert_well_formed_raises_test() ->
    Bad = #manifest{
        first_offset = 0, next_offset = 20, total_size = 999, entries = <<(frag(0, 100))/binary>>
    },
    ?assertError({manifest_not_well_formed, _}, assert_well_formed(Bad)),
    ?assertEqual(
        ok,
        assert_well_formed(#manifest{
            first_offset = 0, next_offset = 0, total_size = 0, entries = <<>>
        })
    ).

check_progress_test() ->
    Old = #manifest{first_offset = 100, next_offset = 500, revision = 7},
    ?assertEqual(ok, check_progress(Old, Old)),
    ?assertEqual(ok, check_progress(Old, Old#manifest{first_offset = 200, next_offset = 600})),
    ?assertMatch(
        {error, {manifest_regression, #{old := {100, 500}, new := {100, 400}}}},
        check_progress(Old, Old#manifest{next_offset = 400})
    ),
    ?assertMatch(
        {error, {manifest_regression, #{new := {50, 500}}}},
        check_progress(Old, Old#manifest{first_offset = 50})
    ).

find_fragment_test() ->
    Ts = erlang:system_time(millisecond),
    Size = 200,
    Fragment = fun(N) ->
        #entry{
            offset = N * 20,
            first_timestamp = Ts - 2000 + N * 20,
            last_timestamp = Ts - 2000 + (N + 1) * 20,
            size = Size,
            uid = N
        }
    end,
    FragmentEntries = entries([Fragment(N) || N <- lists:seq(0, 100)]),
    %% Factor out those fragments into a group.
    GroupUid = rabbitmq_stream_s3:uid(),
    Group = #entry{
        offset = 0, first_timestamp = Ts - 2000, last_timestamp = Ts, kind = group, uid = GroupUid
    },
    Entries = entries([Group | [Fragment(N) || N <- lists:seq(101, 150)]]),
    GetGroup = fun(#group_ref{uid = Uid, kind = Kind, offset = Offset}) ->
        ?assertEqual(GroupUid, Uid),
        ?assertEqual(group, Kind),
        ?assertEqual(0, Offset),
        {ok, FragmentEntries}
    end,
    FindFragment2 = fun(Spec) ->
        {ok, #fragment_ref{offset = FoundOffset}} = find_fragment(Entries, Spec, GetGroup),
        FoundOffset
    end,
    %% The new fragments can be found normally.
    ?assertEqual(2040, FindFragment2({offset, 2050})),
    ?assertEqual(3000, FindFragment2({offset, 10_000})),
    %% The group's fragments can be found recursively.
    ?assertEqual(0, FindFragment2({offset, 0})),
    ?assertEqual(40, FindFragment2({offset, 50})),
    ?assertEqual(40, FindFragment2({timestamp, Ts - 2000 + 50})),
    %% Offset and timestamp assertions on flat fragment lists are omitted here;
    %% they are covered by the property-based tests in prop_SUITE.
    ok.

%% A group object can be missing (a retention deferred-deletion window) or
%% briefly unfetchable (a transient S3 error surviving retries). find_fragment
%% must surface a clean error rather than crash the consumer on a badmatch.
find_fragment_group_fetch_error_is_surfaced_test() ->
    GroupUid = rabbitmq_stream_s3:uid(),
    Entries = entries([
        #entry{
            offset = 0, first_timestamp = 1000, last_timestamp = 2000, kind = group, uid = GroupUid
        }
    ]),
    GetGroup = fun(#group_ref{}) -> {error, not_found} end,
    ?assertEqual(
        {error, {group_fetch_failed, not_found}},
        find_fragment(Entries, {offset, 5}, GetGroup)
    ),
    ?assertEqual(
        {error, {group_fetch_failed, not_found}},
        find_fragment(Entries, {timestamp, 1500}, GetGroup)
    ).

find_fragment_timestamp_boundary_test() ->
    %% A flat fragment list (no group), so this isolates fragment selection.
    %% Each fragment owns 100 offsets and a 1000-unit timestamp span, with a
    %% gap between fragments so the boundary case is unambiguous.
    Size = 200,
    Fragments = [
        %% {Offset, FirstTs, LastTs}
        {0, 1000, 2000},
        {100, 2100, 3000},
        {200, 3100, 4000}
    ],
    Entries = entries([
        #entry{offset = O, first_timestamp = FTs, last_timestamp = LTs, size = Size, uid = N}
     || {N, {O, FTs, LTs}} <- lists:enumerate(0, Fragments)
    ]),
    NoGroup = fun(_) -> error(unexpected_group_fetch) end,
    FindFragment2 = fun(Spec) ->
        {ok, #fragment_ref{offset = FoundOffset}} = find_fragment(Entries, Spec, NoGroup),
        FoundOffset
    end,
    %% A timestamp strictly inside a fragment resolves to that fragment.
    ?assertEqual(0, FindFragment2({timestamp, 1500})),
    ?assertEqual(100, FindFragment2({timestamp, 2500})),
    %% A timestamp in the gap above a fragment snaps to the later fragment,
    %% matching the right-boundary preference Osiris uses for timestamps.
    ?assertEqual(100, FindFragment2({timestamp, 2050})),
    %% Timestamps before the first and after the last fragment clamp to the ends.
    ?assertEqual(0, FindFragment2({timestamp, 500})),
    ?assertEqual(200, FindFragment2({timestamp, 5000})),
    %% The boundary case. A timestamp equal to a fragment's last_ts must resolve
    %% to that fragment, since the chunk at that timestamp is the fragment's last
    %% chunk and lives there. Selecting the next fragment skips it. This mirrors
    %% Osiris, whose segment search treats a segment as too old only when the
    %% timestamp is strictly greater than the segment's end timestamp.
    ?assertEqual(0, FindFragment2({timestamp, 2000})),
    ?assertEqual(100, FindFragment2({timestamp, 3000})),
    ok.

%% Every kind and the extremes of each field survive the entry layout.
entries_round_trip_test() ->
    Entries = [
        #entry{
            offset = 0,
            first_timestamp = -1,
            last_timestamp = -1,
            kind = fragment,
            size = 0,
            uid = 0
        },
        #entry{
            offset = 1, first_timestamp = 10, last_timestamp = 20, kind = group, uid = 16#ffffffff
        },
        #entry{offset = 2, first_timestamp = 30, last_timestamp = 40, kind = kilo_group, uid = 7},
        #entry{
            offset = 16#ffffffffffffffff,
            first_timestamp = 50,
            last_timestamp = 60,
            kind = mega_group,
            size = 16#ffffffffff,
            uid = 8
        }
    ],
    Bin = entries(Entries),
    ?assertEqual(4 * ?ENTRY_B, byte_size(Bin)),
    ?assertEqual(Entries, entry_list(Bin)),
    ?assertEqual(4, num_entries(Bin)),
    ?assertEqual(hd(Entries), first_entry(Bin)),
    ?assertEqual(lists:last(Entries), last_entry(Bin)),
    ?assertEqual(lists:nth(3, Entries), entry_at(2, Bin)),
    ?assertEqual(undefined, entry_at(4, Bin)),
    ?assertEqual(undefined, first_entry(entries([]))),
    ?assertEqual(undefined, last_entry(entries([]))).

start_index_test() ->
    Entries = entries([frag_entry(O) || O <- [10, 20, 30]]),
    ?assertEqual(0, start_index(entries([]), 5)),
    ?assertEqual(0, start_index(Entries, 5)),
    ?assertEqual(0, start_index(Entries, 10)),
    ?assertEqual(0, start_index(Entries, 19)),
    ?assertEqual(1, start_index(Entries, 20)),
    ?assertEqual(2, start_index(Entries, 1000)).

group_round_trip_test() ->
    Entries = entries([frag_entry(O) || O <- [10, 20]]),
    lists:foreach(
        fun(Kind) ->
            Data = serialize_group(Kind, Entries),
            ?assertEqual(?HEADER_SIZE + 2 * ?ENTRY_B, byte_size(Data)),
            ?assertEqual(Entries, parse_group(Data))
        end,
        [group, kilo_group, mega_group]
    ),
    Root = serialize_root(#manifest{first_offset = 10, next_offset = 30, entries = Entries}),
    ?assertError(function_clause, parse_group(Root)).

rebalance_test() ->
    Frags = [frag_entry(O) || O <- [10, 20, 30]],
    Manifest = #manifest{
        first_offset = 10,
        first_timestamp = 100,
        first_last_timestamp = 109,
        next_offset = 40,
        total_size = 300,
        entries = entries(Frags)
    },
    ?assertEqual(false, rebalance_candidate(Manifest, 4)),
    ?assertEqual(
        {group, entries(lists:sublist(Frags, 2)), 0, 2}, rebalance_candidate(Manifest, 2)
    ),
    M1 = apply_edit(rebalance_edit(Manifest, 2, 99), Manifest),
    ?assertEqual(
        [
            #entry{
                offset = 10, first_timestamp = 100, last_timestamp = 209, kind = group, uid = 99
            },
            lists:last(Frags)
        ],
        entry_list(M1#manifest.entries)
    ),
    ?assertEqual(false, rebalance_candidate(M1, 2)).

frag_entry(O) ->
    #entry{offset = O, first_timestamp = O * 10, last_timestamp = O * 10 + 9, size = 100, uid = O}.

-endif.
