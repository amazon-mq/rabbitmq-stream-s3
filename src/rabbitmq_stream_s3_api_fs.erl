%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_api_fs).
-moduledoc """
A file system based implementation of the S3 API for testing purposes.

Each connection has an associated folder and each key for the connection has an
associated file in that folder.
""".

-include_lib("stdlib/include/assert.hrl").
-include_lib("kernel/include/logger.hrl").
-include_lib("kernel/include/file.hrl").

-export([
    get/2,
    get_range/3,
    get_range_async/3,
    put/3,
    stream_put/3,
    stream_data/2,
    stream_finish/2,
    stream_abort/1,
    delete/2,
    list/3,
    check_bucket/1,
    match_async/3,
    handle_async/3,
    cancel_async/2,
    start_link/0
]).

% Auxiliary function for testing
-export([
    get_stream_data/1,
    list_fragments/1,
    clear/0,
    set_data_dir/1
]).

-type async_req() :: reference().
-type async_state() :: term().

-ifdef(TEST).
-export([range_spec_to_location_number/2]).
-endif.

-behaviour(rabbitmq_stream_s3_api).

-type key() :: rabbitmq_stream_s3_api:key().

-spec get(key(), rabbitmq_stream_s3_api:request_opts()) ->
    {ok, binary()} | {error, any()}.
get(Key, Opts) ->
    Timeout = maps:get(timeout, Opts, 5000),
    with_timeout(Timeout, fun() ->
        ?LOG_INFO("Trying to find file ~p in : ~p", [Key, data_dir()]),
        FilePath = key_to_path(Key),
        case file:read_file(FilePath) of
            {ok, _} = Result ->
                Result;
            {error, enoent} ->
                {error, not_found}
        end
    end).

-spec get_range(
    key(),
    rabbitmq_stream_s3_api:range_spec(),
    rabbitmq_stream_s3_api:request_opts()
) ->
    {ok, binary()} | {error, any()}.
get_range(Key, RangeSpec, Opts) ->
    Timeout = maps:get(timeout, Opts, 5000),
    with_timeout(Timeout, fun() ->
        FilePath = key_to_path(Key),
        case file:read_file_info(FilePath) of
            {ok, #file_info{size = FileSize}} ->
                case range_spec_to_location_number(FileSize, RangeSpec) of
                    not_satisfiable ->
                        %% Mirror S3: a range that starts at or beyond the object
                        %% size is answered with 416 (api_aws surfaces a
                        %% non-special-cased status as #{status => _}). The
                        %% previous code fell through to a negative pread offset
                        %% or length, which returned {error, einval} and crashed
                        %% the worker on the {ok,_}|eof case_clause, blocking the
                        %% caller for the full timeout instead.
                        {error, #{status => 416, headers => []}};
                    {Location, Number} ->
                        {ok, Fd} = file:open(FilePath, [read, binary]),
                        Result =
                            case file:pread(Fd, Location, Number) of
                                {ok, Data} ->
                                    {ok, Data};
                                eof ->
                                    {ok, <<>>}
                            end,
                        ok = file:close(Fd),
                        Result
                end;
            {error, enoent} ->
                {error, not_found}
        end
    end).

-doc """
Gets a range of bytes "asynchronously".

Since the FS backend is just for testing, this is not truly async. The caller
process performs the read itself and then sends itself a message with the
result.
""".
-spec get_range_async(
    key(),
    rabbitmq_stream_s3_api:range_spec(),
    rabbitmq_stream_s3_api:request_opts()
) ->
    {ok, async_req(), async_state()} | {error, any()}.
get_range_async(Key, RangeSpec, _Opts) ->
    FilePath = key_to_path(Key),
    Reply =
        case file:read_file_info(FilePath) of
            {ok, #file_info{size = FileSize}} ->
                {ok, Fd} = file:open(FilePath, [read, binary]),
                {Location, Number} = range_spec_to_location_number(FileSize, RangeSpec),
                Data =
                    case file:pread(Fd, Location, Number) of
                        {ok, D} -> D;
                        eof -> <<>>
                    end,
                ok = file:close(Fd),
                {data, Data, done};
            {error, enoent} ->
                {done, {error, not_found}}
        end,
    Req = erlang:make_ref(),
    self() ! {'$async', Req, Reply},
    {ok, Req, undefined}.

-spec put(key(), iodata(), rabbitmq_stream_s3_api:request_opts()) ->
    ok | {error, any()}.
put(Key, Data, Opts) ->
    Timeout = maps:get(timeout, Opts, 5000),
    with_timeout(Timeout, fun() ->
        ?LOG_INFO("Writing file ~p in : ~p", [Key, data_dir()]),
        FilePath = key_to_path(Key),
        ok = filelib:ensure_path(filename:dirname(FilePath)),
        Result = write_result(file:write_file(FilePath, Data, write_modes())),
        ?LOG_INFO("Write result: ~p", [Result]),
        Result
    end).

%% Mirrors `If-None-Match: *` in the AWS backend: an exclusive open fails with
%% `eexist` when the file already exists.
write_modes() ->
    case rabbitmq_stream_s3_config:conditional_writes_enabled() of
        true -> [exclusive];
        false -> []
    end.

write_result({error, eexist}) -> {error, precondition_failed};
write_result(Result) -> Result.

-spec delete(key() | [key()], rabbitmq_stream_s3_api:request_opts()) ->
    ok | {error, any()}.
delete(Key, Opts) when is_binary(Key) andalso is_map(Opts) ->
    delete([Key], Opts);
delete(Keys, Opts) when is_list(Keys) andalso is_map(Opts) ->
    Timeout = maps:get(timeout, Opts, 5000),
    with_timeout(Timeout, fun() ->
        Result = lists:filtermap(
            fun(K) ->
                case file:delete(key_to_path(K)) of
                    ok ->
                        false;
                    %% S3 DeleteObject/DeleteObjects is idempotent: deleting a
                    %% key that does not exist succeeds (204 / no per-key error).
                    %% Mirror that here so the FS backend does not diverge and
                    %% report a spurious error for an already-absent key.
                    {error, enoent} ->
                        false;
                    Error ->
                        {true, {K, Error}}
                end
            end,
            Keys
        ),
        case Result of
            [] -> ok;
            _ -> {error, Result}
        end
    end).

%% A prefix need not end at a directory, as with the root prefix
%% `metadata/root.', so this lists the prefix's directory and filters.
list(Prefix, _Continuation, Opts) when is_binary(Prefix) ->
    Dir =
        case binary:last(Prefix) of
            $/ -> key_to_path(Prefix);
            _ -> filename:dirname(key_to_path(Prefix))
        end,
    Keys = lists:sort([
        Key
     || F <- filelib:wildcard(binary_to_list(filename:join(Dir, "**/*"))),
        not filelib:is_dir(F),
        Key <- [path_to_key(list_to_binary(F))],
        binary:longest_common_prefix([Key, Prefix]) =:= byte_size(Prefix)
    ]),
    case Opts of
        #{start_after := StartAfter} -> {ok, [K || K <- Keys, K > StartAfter], done};
        #{} -> {ok, Keys, done}
    end.

%% The file-system backend's "bucket" is its data directory. It is accessible
%% when the directory exists or can be created, mirroring the on-demand
%% directory creation that stream_put/3 performs.
-doc "Nothing to supervise: this backend is file I/O and authorizes nothing.".
-spec start_link() -> ignore.
start_link() ->
    ignore.

-spec check_bucket(rabbitmq_stream_s3_api:request_opts()) ->
    ok | {error, no_such_bucket | access_denied | term()}.
check_bucket(_Opts) ->
    case filelib:ensure_path(data_dir()) of
        ok -> ok;
        {error, _} = Err -> Err
    end.

-spec match_async(
    Msg :: term(),
    Reqs :: #{async_req() := async_state()},
    CancelledReqs :: #{async_req() => _}
) ->
    {ok, async_req()} | {cancelled, async_req(), final | more} | error.
match_async({'$async', Req, _Msg}, Reqs, _CancelledReqs) when is_map_key(Req, Reqs) ->
    {ok, Req};
match_async({'$async', Req, _Msg}, _Reqs, CancelledReqs) when is_map_key(Req, CancelledReqs) ->
    {cancelled, Req, final};
match_async(_Msg, _Reqs, _CancelledReqs) ->
    error.

-spec handle_async(Msg :: term(), async_req(), async_state()) ->
    {continue, async_state()}
    | {data, binary(), async_state() | done}
    | {done, ok | {error, any()}}.
handle_async({'$async', Req, Msg}, Req, undefined) ->
    Msg.

-spec cancel_async(async_req(), async_state()) -> ok.
cancel_async(_Req, _State) ->
    ok.

-spec stream_put(key(), pos_integer(), rabbitmq_stream_s3_api:request_opts()) ->
    {ok, async_state()} | {error, any()}.
stream_put(Key, _ContentLength, _Opts) ->
    FilePath = key_to_path(Key),
    ok = filelib:ensure_path(filename:dirname(FilePath)),
    case write_result(file:open(FilePath, [write, raw, binary | write_modes()])) of
        {ok, Fd} -> {ok, {Fd, 0}};
        {error, _} = Err -> Err
    end.

-spec stream_data(async_state(), iodata()) -> async_state().
stream_data({Fd, Crc0}, Data) ->
    ok = file:write(Fd, Data),
    {Fd, erlang:crc32(Crc0, Data)}.

-spec stream_finish(async_state(), non_neg_integer()) -> ok | {error, any()}.
stream_finish({Fd, Crc}, Crc32) ->
    ok = file:close(Fd),
    case Crc of
        Crc32 -> ok;
        _ -> {error, {checksum_mismatch, #{expected => Crc32, actual => Crc}}}
    end.

-spec stream_abort(async_state()) -> ok.
stream_abort({Fd, _Crc}) ->
    %% Release the open file descriptor that stream_put/3 acquired. The partial
    %% file is left on disk as an orphan (it is never referenced by a persisted
    %% manifest), matching the real backend where an aborted PUT writes no
    %% committed object.
    _ = file:close(Fd),
    ok.

-spec get_stream_data(StreamName) ->
    {ok, Manifest, [FragmentFile]} | {error, not_found}
when
    StreamName :: binary(),
    Manifest :: file:filename() | undefined,
    FragmentFile :: file:filename().
get_stream_data(StreamName0) ->
    DataDir = binary_to_list(data_dir()),
    StreamNameWildcard = binary_to_list(<<"*", StreamName0/binary, "*">>),
    case filelib:wildcard(filename:join([DataDir, "**", StreamNameWildcard])) of
        [] ->
            {error, not_found};
        [StreamDir | _] ->
            Manifest =
                case filelib:wildcard(filename:join([StreamDir, "**", "*manifest"])) of
                    [] -> undefined;
                    [ManifestFile | _] -> ManifestFile
                end,
            Fragments = filelib:wildcard(
                filename:join(
                    [
                        DataDir,
                        "**",
                        StreamNameWildcard,
                        "**",
                        "*.fragment"
                    ]
                )
            ),
            {ok, Manifest, Fragments}
    end.

-doc "Returns the sorted first offsets of fragment files stored for the given stream.".
-spec list_fragments(StreamName :: binary()) -> [osiris:offset()].
list_fragments(StreamName) ->
    case get_stream_data(StreamName) of
        {ok, _Manifest, Fragments} ->
            lists:sort([
                list_to_integer(filename:basename(F, ".fragment"))
             || F <- Fragments
            ]);
        _ ->
            []
    end.

-spec clear() -> ok | {error, any()}.
clear() ->
    file:del_dir_r(data_dir()).

-spec set_data_dir(string()) -> ok.
set_data_dir(DataDir) ->
    application:set_env(rabbitmq_stream_s3, api_fs_data_dir, DataDir).

-doc """
Returns the data directory as a binary. `filelib:wildcard/1` only accepts
strings, so callers that list files must convert with `binary_to_list/1`.
`path_to_key/1` expects binary input.
""".
-spec data_dir() -> file:filename_all().
data_dir() ->
    Dir = rabbitmq_stream_s3_config:api_fs_data_dir(),
    ?assertNotEqual(undefined, Dir),
    iolist_to_binary(Dir).

-spec key_to_path(rabbitmq_stream_s3_api:key()) -> binary().
key_to_path(Key) ->
    filename:join(data_dir(), Key).

path_to_key(Path) ->
    DataDir = data_dir(),
    Len = byte_size(DataDir) + 1,
    binary:part(iolist_to_binary(Path), Len, byte_size(iolist_to_binary(Path)) - Len).

with_timeout(Timeout, Fun) ->
    Self = self(),
    Pid = spawn(fun() -> Self ! {self(), Fun()} end),
    receive
        {Pid, Result} -> Result
    after Timeout ->
        ?LOG_INFO(?MODULE_STRING ": operation timeouted"),
        exit(Pid, kill),
        {error, timeout}
    end.

range_spec_to_location_number(FileSize, SuffixRange) when
    is_integer(SuffixRange), SuffixRange < 0
->
    %% bytes=-N (suffix): the last N bytes. S3 returns the whole object when
    %% N >= size rather than erroring, so clamp the start at 0 instead of
    %% letting FileSize + SuffixRange go negative (which crashed pread).
    Location = max(0, FileSize + SuffixRange),
    {Location, FileSize - Location};
range_spec_to_location_number(FileSize, SuffixRange) when is_integer(SuffixRange) ->
    Location = 0,
    Number = min(SuffixRange, FileSize),
    {Location, Number};
range_spec_to_location_number(FileSize, {StartByte, _}) when StartByte >= FileSize ->
    %% A range starting at or beyond the object is unsatisfiable: S3 answers 416.
    not_satisfiable;
range_spec_to_location_number(FileSize, {StartByte, EndByte}) ->
    Number =
        case EndByte of
            undefined -> FileSize - StartByte;
            _ -> EndByte - StartByte + 1
        end,
    {StartByte, Number}.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

match_async_test() ->
    Ref = make_ref(),
    ?assertEqual({ok, Ref}, match_async({'$async', Ref, data}, #{Ref => state}, #{})),
    ?assertEqual({cancelled, Ref, final}, match_async({'$async', Ref, data}, #{}, #{Ref => ok})),
    ?assertEqual(error, match_async({'$async', Ref, data}, #{}, #{})),
    ?assertEqual(error, match_async(other_message, #{}, #{})),
    ok.

-endif.
