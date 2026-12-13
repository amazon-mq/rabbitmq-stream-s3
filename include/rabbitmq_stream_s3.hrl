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

