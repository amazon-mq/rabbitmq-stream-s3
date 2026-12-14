%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_group_store).
-moduledoc """
Fetches group objects of the manifest tree from the remote tier.

The first plain group of each stream can be cached in a public ETS table,
because retention evaluates it on every cycle and a group object never changes
once written. `rabbitmq_stream_s3_manifest` parses the objects.
""".

-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3, [group_ref]).

-export([
    init/0,
    get_group_fun/1,
    get_group_fun/2,
    get_cached_group_fun/1,
    clear_group_cache/2,
    evict_group_cache/1
]).

-type get_group_fun() :: rabbitmq_stream_s3_fragment_iterator:get_group_fun().

%% Keyed by stream_id(), with values of {#group_ref{}, entries()}.
-define(FIRST_GROUPS, rabbitmq_stream_s3_group_store_first_groups).

%% What a group fetch costs a caller that is prepared to wait for it. The
%% timeout is per attempt and is spent in the pool checkout when the pool is
%% saturated, so the worst case is the two multiplied plus the sleeps between.
-define(GROUP_FETCH_TIMEOUT_MS, 5_000).
-define(GROUP_FETCH_RETRIES, 2).

-doc "Create the first-group cache ETS table.".
-spec init() -> ok.
init() ->
    _ = ets:new(?FIRST_GROUPS, [named_table, public, set, {read_concurrency, true}]),
    ok.

-doc """
Returns a function that downloads group objects and returns their entries. Used by the fragment iterator and offset resolution.
Always downloads fresh from S3.
""".
-spec get_group_fun(stream_id()) -> get_group_fun().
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
    get_group_fun().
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
-spec get_cached_group_fun(stream_id()) -> get_group_fun().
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
            {ok, rabbitmq_stream_s3_manifest:parse_group(Data)};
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
