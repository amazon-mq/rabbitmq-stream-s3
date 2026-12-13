%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

%% Prefer binaries for filenames. This is a subtype of file:filename_all().
%% Binaries represent ASCII in a much more compact fashion than lists.
-type filename() :: binary().
-type directory() :: binary().

%% Segment and fragment file header size. 4 bytes for the magic and 4 bytes for
%% the version.
-define(SEGMENT_HEADER_B, 8).
-define(SEGMENT_VERSION, 1).
-define(SEGMENT_HEADER, <<"OSIL", ?SEGMENT_VERSION:32/unsigned>>).
-define(IDX_HEADER_B, 8).
-define(IDX_VERSION, 1).
-define(IDX_HEADER, ?IDX_HEADER(<<>>)).
-define(IDX_HEADER(Rem), <<"OSII", ?IDX_VERSION:32/unsigned, Rem/binary>>).
-define(INDEX_RECORD_SIZE_B, 29).

-define(CHUNK_HEADER_B, 48).
-define(MAX_FILTER_SIZE, 255).
-define(CHNK_USER, 0).
-define(CHNK_TRK_DELTA, 1).
-define(CHNK_TRK_SNAPSHOT, 2).
-define(REC_MATCH_SIMPLE(Len, Rem),
    <<0:1, Len:31/unsigned, Rem/binary>>
).
-define(REC_MATCH_SUBBATCH(CompType, NumRec, UncompLen, Len, Rem), <<
    1:1,
    CompType:3/unsigned,
    _:4/unsigned,
    NumRecs:16/unsigned,
    UncompressedLen:32/unsigned,
    Len:32/unsigned,
    Rem/binary
>>).

%% The index which is concatenated in with segment files.
-define(REMOTE_IDX_VERSION, 1).
-define(REMOTE_IDX_MAGIC, "OSII").
-define(REMOTE_IDX_HEADER, <<?REMOTE_IDX_MAGIC, ?REMOTE_IDX_VERSION:32/unsigned>>).
-define(REMOTE_IDX_HEADER_SIZE, 8).

%% Counter indexes from osiris_log.erl:
-define(C_OSIRIS_LOG_OFFSET, 1).
-define(C_OSIRIS_LOG_FIRST_OFFSET, 2).
-define(C_OSIRIS_LOG_FIRST_TIMESTAMP, 3).
-define(C_OSIRIS_LOG_CHUNKS, 4).
-define(C_OSIRIS_LOG_SEGMENTS, 5).

-define(FRAGMENT_VERSION, 1).

-define(INDEX_RECORD(Offset, Timestamp, FragmentFilePos), <<
    Offset:64/unsigned,
    Timestamp:64/signed,
    %% Position of the chunk in the fragment object's data, that is,
    %% relative to the end of the 8-byte fragment header.
    FragmentFilePos:32/unsigned
>>).
%% offset (8) + timestamp (8) + segment file pos (4) = 20.
-define(INDEX_RECORD_B, 20).

%% Manifest tree.
-define(MANIFEST_ROOT_VERSION, 2).
-define(MANIFEST_ROOT_MAGIC, "OSIR").
-define(MANIFEST_GROUP_VERSION, 1).
-define(MANIFEST_GROUP_MAGIC, "OSIG").
-define(MANIFEST_KILO_GROUP_VERSION, 1).
-define(MANIFEST_KILO_GROUP_MAGIC, "OSIK").
-define(MANIFEST_MEGA_GROUP_VERSION, 1).
-define(MANIFEST_MEGA_GROUP_MAGIC, "OSIM").

%% NOTE: "kind" also happens to be the height in the tree.
-define(MANIFEST_KIND_FRAGMENT, 0).
-define(MANIFEST_KIND_GROUP, 1).
-define(MANIFEST_KIND_KILO_GROUP, 2).
-define(MANIFEST_KIND_MEGA_GROUP, 3).

%% The root and all groups have the same header.
%% * magic (4)
%% * version (4)
%% * first offset (8)
%% * next offset (8)
%% * first timestamp (8)
%% * first last timestamp (8)
%% * size (9)
%% = 49 bytes
-define(MANIFEST_HEADER_SIZE, 49).

%% The root has the shared header, then the root's own metadata and history,
%% then the epoch history, then the entries. See
%% `rabbitmq_stream_s3_manifest:serialize_root/2'.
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
-define(EPOCH_ENTRY(Epoch, LastChunkId), <<
    Epoch:64/unsigned,
    LastChunkId:64/unsigned
>>).

%% Helper macros to form #manifest.entries array entries. Entries may either
%% point to fragments directly, or point to groups of fragments that have been
%% "rebalanced" out of the manifest root. These entries have different contents
%% but share the same amount of space - to make the entries arrays compact even
%% when there are thousands of fragments.
%%
%% Fragment and group entries share the same 34-byte layout, differentiated by
%% the Kind field. Both store the first offset, first timestamp, last
%% timestamp, size, and UID. For groups, Size is zero and UID identifies the
%% group object. For fragments, Size is the segment data size and UID
%% identifies the fragment object.
-define(ENTRY_B, 34).
-define(ENTRY(Offset, FirstTs, LastTs, Kind, Size, Uid), <<
    Offset:64/unsigned,
    FirstTs:64/signed,
    LastTs:64/signed,
    Kind:8/unsigned,
    Size:40/unsigned,
    Uid:32/unsigned
>>).
-define(ENTRY(Offset, FirstTs, LastTs, Kind, Size, Uid, Rest), <<
    Offset:64/unsigned,
    FirstTs:64/signed,
    LastTs:64/signed,
    Kind:8/unsigned,
    %% 40 bits can describe segment data of up to 1 TiB.
    %% 2^40 == 1024^4
    Size:40/unsigned,
    %% 32 bits of entropy. See the uid() type.
    Uid:32/unsigned,
    Rest/binary
>>).

%% 64 MiB (2^26 B)
-define(MAX_FRAGMENT_SIZE_B, 67_108_864).
%% %% 1 GiB (2^30 B)
%% -define(MAX_SEGMENT_SIZE_BYTES, 1_073_741_824).
%% 1/2 GiB (2^29 B), reduced to 1 MiB in tests to trigger segment rolls.
-ifdef(TEST).
-define(MAX_SEGMENT_SIZE_BYTES, 1_048_576).
-else.
-define(MAX_SEGMENT_SIZE_BYTES, 536_870_912).
-endif.

%% The name of a stream. This is a unique identifier for an incarnation of a
%% stream, meaning that it will not be identical if you delete a stream queue
%% and recreate it. RabbitMQ sets these to be the vhost name, stream name and
%% creation timestamp, concatenated with "_".
-type stream_id() :: binary().

