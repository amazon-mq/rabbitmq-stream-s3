%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3).

-include("include/rabbitmq_stream_s3.hrl").

-export_record([fragment_ref, manifest_ref, group_ref]).

%% A pointer to a fragment object. Together with the stream ID this has all
%% the necessary info to construct the fragment's S3 key and locate the index
%% boundary within the object.
-record #fragment_ref{
    offset :: rabbitmq_stream_s3:offset(),
    uid :: rabbitmq_stream_s3:uid(),
    size :: non_neg_integer()
}.

%% A pointer to a manifest root object. The revision is the Khepri revision the
%% root was committed at, or would have been if its commit had succeeded.
-record #manifest_ref{
    epoch :: rabbitmq_stream_s3:epoch(),
    uid :: rabbitmq_stream_s3:uid(),
    revision = 0 :: non_neg_integer()
}.

%% A pointer to a group object. Together with the stream ID this has all of
%% the necessary info to create the group's object key.
-record #group_ref{
    offset :: rabbitmq_stream_s3:offset(),
    kind :: rabbitmq_stream_s3:group_kind(),
    uid :: rabbitmq_stream_s3:uid()
}.

-doc """
A unique, randomly generated ID.

This is represented as a 32-bit unsigned integer. All manifest entries
(fragments and groups) share the same 34-byte layout with a 32-bit UID field.
The UID is included in S3 object keys to prevent overwrites when competing
writers upload to the same offset range.

With 32 bits and N competing pairs, collision probability is ~N^2/2^32. In
practice, elections producing competing uploads at the same offset are rare,
so 32 bits is sufficient.
""".
-nominal uid() :: 0..16#ffffffff.

-doc """
An Osiris offset: a record offset or the offset of a chunk's first record
(its chunk ID).

This is nominal so that Dialyzer reports an offset passed where an epoch,
a byte offset or a UID is expected. Plain integers, such as those returned
by Osiris functions, are still accepted.
""".
-nominal offset() :: osiris:offset().

-doc "An Osiris epoch.".
-nominal epoch() :: osiris:epoch().

-doc "A position in bytes within a file, an object or a buffer.".
-nominal byte_offset() :: non_neg_integer().

-doc """
A key within a bucket.

This identifies an object. Typically keys look like Unix paths, for example
`<<"rabbitmq/stream/data/__sq_12346786783/00000000000000000000.fragment">>`.
""".
-type key() :: binary().

-doc """
What a manifest entry points to: a fragment, or a group object. A group holds
fragments, a kilo-group holds groups and a mega-group holds kilo-groups.
""".
-type kind() :: fragment | group_kind().
-type group_kind() :: group | kilo_group | mega_group.

-type milliseconds() :: non_neg_integer().

%% Subset of osiris:retention_spec(), as a map.
-type retention_spec() :: #{
    max_bytes := non_neg_integer(),
    max_age := milliseconds()
}.

-type range() :: empty | {From :: offset(), To :: offset()}.

-export_type([
    uid/0,
    offset/0,
    epoch/0,
    byte_offset/0,
    key/0,
    kind/0,
    group_kind/0,
    milliseconds/0,
    retention_spec/0,
    range/0
]).

-export([
    uid/0,
    format_uid/1,
    ensure_stream_id/1,
    offset_filename/2,
    ref_key/2,
    manifest_key/2,
    root_prefix/1,
    parse_root_filename/1,
    group_key/2,
    group_name/1,
    next_group/1,
    fragment_key/2,
    fragment_key/3,
    stream_prefix/1,
    key_stream_id/1,
    split_key/1,
    index_file_offset/1,
    fragment_key_offset/1,
    segment_file_offset/1
]).

-doc "Creates a new random UID.".
-spec uid() -> uid().
uid() ->
    <<Uid:32/unsigned>> = crypto:strong_rand_bytes(4),
    Uid.

-doc """
Converts an `osiris:name()` (binary or string) to a `stream_id()` binary.

In practice, stream names are always binaries by the time they reach this
plugin (see `rabbit_stream_queue:stream_name/1` which produces a base64url
binary). This function provides defense-in-depth: if a list were to arrive,
it handles Unicode correctly rather than crashing with `badarg` on any
codepoint > 255 as `iolist_to_binary/1` would.
""".
-spec ensure_stream_id(osiris:name()) -> stream_id().
ensure_stream_id(Name) when is_binary(Name) ->
    Name;
ensure_stream_id(Name) when is_list(Name) ->
    case unicode:characters_to_binary(Name) of
        Bin when is_binary(Bin) -> Bin;
        _ -> error({invalid_stream_name, Name})
    end.

-doc "Formats a UID as human-readable text".
-spec format_uid(uid()) -> <<_:64>>.
format_uid(Uid) when is_integer(Uid) andalso Uid >= 0 andalso Uid =< 16#ffffffff ->
    binary:encode_hex(<<Uid:32/unsigned>>, lowercase).

%% The inverse of `format_uid/1'. Raises `badarg' for anything else, including
%% upper case hex, which `format_uid/1' does not write.
-spec parse_uid(binary()) -> uid().
parse_uid(<<_:8/binary>> = Hex) ->
    <<Uid:32/unsigned>> = binary:decode_hex(Hex),
    case format_uid(Uid) of
        Hex -> Uid;
        _ -> error(badarg)
    end;
parse_uid(_) ->
    error(badarg).

-doc """
Creates a basename of a file or key which corresponds to the offset with the
given suffix.

The offset is padded with leading zeroes to a width of 20.
""".
-spec offset_filename(offset(), Suffix :: binary()) -> filename().
offset_filename(Offset, Suffix) when is_integer(Offset) andalso is_binary(Suffix) ->
    <<(pad_zeroes(Offset))/binary, $., Suffix/binary>>.

-spec pad_zeroes(offset()) -> <<_:20 * 8>>.
pad_zeroes(Offset) ->
    %% Same as `io_lib:format("~20..0B", [Offset])` but much more efficient.
    %% NOTE: 2^64 is 20 digits.
    Num = integer_to_binary(Offset),
    Pad = 20 - byte_size(Num),
    case Pad > 0 of
        true ->
            <<(binary:copy(<<$0>>, Pad))/binary, Num/binary>>;
        false ->
            Num
    end.

-doc "Returns the S3 key for any ref type.".
-spec ref_key(stream_id(), #fragment_ref{} | #group_ref{} | #manifest_ref{}) -> key().
ref_key(StreamId, #fragment_ref{} = Ref) -> fragment_key(StreamId, Ref);
ref_key(StreamId, #group_ref{} = Ref) -> group_key(StreamId, Ref);
ref_key(StreamId, #manifest_ref{} = Ref) -> manifest_key(StreamId, Ref).

-doc """
Creates the key for the given stream and manifest ref. The revision comes first
and is padded, so a LIST returns a stream's roots in commit order.
""".
-spec manifest_key(stream_id(), #manifest_ref{}) -> key().
manifest_key(StreamId, #manifest_ref{revision = Revision, epoch = Epoch, uid = Uid}) when
    is_binary(StreamId)
->
    EpochBin = integer_to_binary(Epoch),
    <<
        (root_prefix(StreamId))/binary,
        (pad_zeroes(Revision))/binary,
        $.,
        EpochBin/binary,
        $.,
        (format_uid(Uid))/binary,
        ".manifest"
    >>.

-doc "The prefix of every root key of a stream.".
-spec root_prefix(stream_id()) -> key().
root_prefix(StreamId) when is_binary(StreamId) ->
    <<"rabbitmq/stream/", StreamId/binary, "/metadata/root.">>.

-doc """
Parses the filename of a root key, the part after `metadata/`. Returns the
ref, or `error` for any other filename.
""".
-spec parse_root_filename(binary()) -> {ok, #manifest_ref{}} | error.
parse_root_filename(Filename) ->
    case binary:split(Filename, <<".">>, [global]) of
        [<<"root">>, RevBin, EpochBin, UidBin, <<"manifest">>] ->
            try
                {ok, #manifest_ref{
                    revision = binary_to_integer(RevBin),
                    epoch = binary_to_integer(EpochBin),
                    uid = parse_uid(UidBin)
                }}
            catch
                error:badarg -> error
            end;
        _ ->
            error
    end.

-spec manifest_key(stream_id(), binary(), uid(), binary()) -> key().
manifest_key(StreamId, Prefix, Uid, Suffix) when
    is_binary(StreamId) andalso is_binary(Prefix) andalso is_integer(Uid) andalso is_binary(Suffix)
->
    <<"rabbitmq/stream/", StreamId/binary, "/metadata/", Prefix/binary, $.,
        (format_uid(Uid))/binary, $., Suffix/binary>>.

-doc "Creates the key for the given group".
-spec group_key(stream_id(), #group_ref{}) -> key().
group_key(StreamId, #group_ref{uid = Uid, kind = Kind, offset = Offset}) ->
    manifest_key(StreamId, pad_zeroes(Offset), Uid, group_name(Kind)).

%% TODO: this should be private.
-spec group_name(group_kind()) -> binary().
group_name(group) -> <<"group">>;
group_name(kilo_group) -> <<"kgroup">>;
group_name(mega_group) -> <<"mgroup">>.

-doc "Returns next largest group above the given group".
-spec next_group(kind()) -> group_kind().
next_group(fragment) -> group;
next_group(group) -> kilo_group;
next_group(kilo_group) -> mega_group.

-doc "Returns the key for the given fragment ref".
-spec fragment_key(stream_id(), #fragment_ref{}) -> key().
fragment_key(StreamId, #fragment_ref{offset = Offset, uid = Uid}) ->
    fragment_key(StreamId, Offset, Uid).

-doc "Returns the key for the given fragment offset and UID".
-spec fragment_key(stream_id(), offset(), uid()) -> key().
fragment_key(StreamId, Offset, Uid) when
    is_binary(StreamId) andalso is_integer(Offset) andalso is_integer(Uid)
->
    Filename = <<(pad_zeroes(Offset))/binary, $., (format_uid(Uid))/binary, ".fragment">>,
    stream_data_key(StreamId, Filename).

-spec stream_data_key(stream_id(), filename()) -> key().
stream_data_key(StreamId, Filename) when is_binary(StreamId) andalso is_binary(Filename) ->
    <<"rabbitmq/stream/", StreamId/binary, "/data/", Filename/binary>>.

-doc """
Returns the S3 key prefix under which all of a stream's objects live.

Includes the trailing slash so the prefix ends on a path boundary. This is
required for correctness: stream IDs derive from user-controlled vhost and
queue names, so one stream ID can be a textual prefix of another. Without the
delimiter, a LIST on this prefix could match a sibling stream's objects.
""".
-spec stream_prefix(stream_id()) -> key().
stream_prefix(StreamId) when is_binary(StreamId) ->
    <<"rabbitmq/stream/", StreamId/binary, "/">>.

-doc """
Extracts the stream ID from any of this plugin's object keys.

Returns `undefined` for a key which does not follow the layout built by
`stream_prefix/1`, for example an object in the bucket which was not written
by this plugin.
""".
-spec key_stream_id(key()) -> stream_id() | undefined.
key_stream_id(Key) ->
    case split_key(Key) of
        {StreamId, _Rest} when StreamId =/= <<>> -> StreamId;
        _ -> undefined
    end.

-doc """
Splits any of this plugin's object keys into its stream ID and the part of the
key after the stream prefix built by `stream_prefix/1`, or `undefined` for a
key that does not follow that layout.

This is the single place the `rabbitmq/stream/<id>/` layout is decoded:
`key_stream_id/1` and `rabbitmq_stream_s3_gc:parse_key/1` both build on it
rather than re-parsing the prefix, so a change to the key scheme is made once.
""".
-spec split_key(key()) -> {stream_id(), binary()} | undefined.
split_key(<<"rabbitmq/stream/", Rest/binary>>) ->
    case binary:split(Rest, <<"/">>) of
        [StreamId, Tail] -> {StreamId, Tail};
        _ -> undefined
    end;
split_key(_Key) ->
    undefined.

-doc "Extracts the first offset from a segment filename".
-spec segment_file_offset(file:filename_all()) -> offset().
segment_file_offset(Filename) ->
    filename_offset(filename:basename(Filename, <<".segment">>)).

-doc "Extracts the first offset from an index filename".
-spec index_file_offset(file:filename_all()) -> offset().
index_file_offset(Filename) ->
    filename_offset(filename:basename(Filename, <<".index">>)).

-doc "Extracts the first offset from a fragment key".
-spec fragment_key_offset(key()) -> offset().
fragment_key_offset(Key) ->
    filename_offset(filename:rootname(filename:basename(Key, <<".fragment">>))).

-spec filename_offset(file:filename_all()) -> offset().
filename_offset(Basename) when is_binary(Basename) ->
    binary_to_integer(Basename);
filename_offset(Basename) when is_list(Basename) ->
    list_to_integer(Basename).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

format_uid_test() ->
    ?assertEqual(<<"00000000">>, format_uid(0)),
    ?assertEqual(<<"ffffffff">>, format_uid(16#ffffffff)),
    ?assertError(function_clause, format_uid(16#100000000)),
    ?assertError(function_clause, format_uid(-1)),
    ok.

parse_uid_test() ->
    ?assertEqual(16#0a1b2c3d, parse_uid(<<"0a1b2c3d">>)),
    ?assertEqual(16#ffffffff, parse_uid(format_uid(16#ffffffff))),
    ?assertError(badarg, parse_uid(<<"0A1B2C3D">>)),
    ?assertError(badarg, parse_uid(<<"-1">>)),
    ?assertError(badarg, parse_uid(<<"0a1b2c3d4">>)),
    ?assertError(badarg, parse_uid(<<"0a1b2c3g">>)).

parse_root_filename_rejects_malformed_uids_test() ->
    ?assertMatch(
        {ok, #manifest_ref{revision = 7, epoch = 3, uid = 16#aabb0011}},
        parse_root_filename(<<"root.00000000000000000007.3.aabb0011.manifest">>)
    ),
    ?assertEqual(error, parse_root_filename(<<"root.7.3.-1.manifest">>)),
    ?assertEqual(error, parse_root_filename(<<"root.7.3.aabb00112.manifest">>)).

index_file_offset_test() ->
    %% Relative? Absolute? No directory at all? Doesn't matter. The answer
    %% is the same.
    ?assertEqual(100, index_file_offset(<<"00000000000000000100.index">>)),
    ?assertEqual(100, index_file_offset(<<"path/to/00000000000000000100.index">>)),
    ?assertEqual(100, index_file_offset(<<"/path/to/00000000000000000100.index">>)),
    ok.

fragment_key_offset_test() ->
    StreamId = <<"__my-stream">>,
    ?assertEqual(0, fragment_key_offset(fragment_key(StreamId, 0, 16#deadbeef))),
    ?assertEqual(1234, fragment_key_offset(fragment_key(StreamId, 1234, 16#deadbeef))),
    ok.

key_stream_id_test() ->
    StreamId = <<"__my-stream">>,
    ?assertEqual(StreamId, key_stream_id(fragment_key(StreamId, 100, 16#deadbeef))),
    ?assertEqual(
        StreamId, key_stream_id(manifest_key(StreamId, #manifest_ref{epoch = 1, uid = 2}))
    ),
    Ref = #manifest_ref{revision = 12, epoch = 3, uid = 16#00ab00cd},
    <<"rabbitmq/stream/__my-stream/metadata/", Filename/binary>> = manifest_key(StreamId, Ref),
    ?assertEqual(<<"root.00000000000000000012.3.00ab00cd.manifest">>, Filename),
    ?assertEqual({ok, Ref}, parse_root_filename(Filename)),
    ?assertEqual(error, parse_root_filename(<<"00000000000000000012.00ab00cd.group">>)),
    %% Keys which this plugin never writes.
    ?assertEqual(undefined, key_stream_id(<<"some/other/key">>)),
    ?assertEqual(undefined, key_stream_id(<<"rabbitmq/stream/">>)),
    ?assertEqual(undefined, key_stream_id(<<"rabbitmq/stream//data/x">>)),
    ok.

ensure_stream_id_binary_passthrough_test() ->
    %% Binary stream IDs (the normal case) pass through unchanged.
    ?assertEqual(<<"my-stream">>, ensure_stream_id(<<"my-stream">>)).

ensure_stream_id_ascii_list_test() ->
    %% ASCII list (Latin-1 subset) converts correctly.
    ?assertEqual(<<"hello">>, ensure_stream_id("hello")).

ensure_stream_id_unicode_list_test() ->
    %% Non-ASCII Unicode list: snowman (U+2603).
    %% This would be silently corrupted by iolist_to_binary/1.
    ?assertEqual(<<"☃"/utf8>>, ensure_stream_id([16#2603])),
    %% Pirate flag is a grapheme cluster: U+1F3F4 U+200D U+2620 U+FE0F
    PirateFlag = [16#1F3F4, 16#200D, 16#2620, 16#FE0F],
    Expected = unicode:characters_to_binary(PirateFlag),
    ?assertEqual(Expected, ensure_stream_id(PirateFlag)).

ensure_stream_id_invalid_test() ->
    %% A list that is not a valid Unicode character list raises.
    ?assertError({invalid_stream_name, _}, ensure_stream_id([16#D800])).

-endif.
