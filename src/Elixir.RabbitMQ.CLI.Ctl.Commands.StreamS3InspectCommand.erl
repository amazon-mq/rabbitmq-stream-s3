%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module('Elixir.RabbitMQ.CLI.Ctl.Commands.StreamS3InspectCommand').

-behaviour('Elixir.RabbitMQ.CLI.CommandBehaviour').

-export([
    scopes/0,
    switches/0,
    aliases/0,
    usage/0,
    usage_additional/0,
    banner/2,
    validate/2,
    merge_defaults/2,
    run/2,
    output/2,
    formatter/0,
    description/0,
    help_section/0
]).

scopes() ->
    [streams].

switches() ->
    [{revision, integer}, {at, string}].

aliases() ->
    [].

description() ->
    <<"Shows a stream's manifest root as it was at a revision or a time">>.

help_section() ->
    {plugin, stream}.

validate([], _Opts) ->
    {validation_failure, not_enough_args};
validate([_Name], #{revision := _, at := _}) ->
    {validation_failure, {bad_argument, <<"Use --revision or --at, not both">>}};
validate([_Name], #{at := At}) ->
    case parse_time(At) of
        {ok, _} -> ok;
        error -> {validation_failure, {bad_argument, <<"--at must be RFC 3339 or milliseconds">>}}
    end;
validate([_Name], _Opts) ->
    ok;
validate(_, _Opts) ->
    {validation_failure, too_many_args}.

merge_defaults(Args, Opts) ->
    {Args, maps:merge(#{vhost => <<"/">>}, Opts)}.

usage() ->
    <<"stream_s3_inspect <stream> [--vhost <vhost>] [--revision <revision> | --at <time>]">>.

usage_additional() ->
    [
        [<<"<stream>">>, <<"The name of the stream.">>],
        [<<"--vhost <vhost>">>, <<"The virtual host of the stream.">>],
        [<<"--revision <revision>">>, <<"Show the root committed at this revision.">>],
        [
            <<"--at <time>">>,
            <<"Show the root that was current at this time, as RFC 3339 or milliseconds since the epoch.">>
        ]
    ].

run([Name], #{node := NodeName, vhost := VHost, timeout := Timeout} = Opts) ->
    Selector =
        case Opts of
            #{revision := Revision} ->
                {revision, Revision};
            #{at := At} ->
                {ok, Ms} = parse_time(At),
                {at, Ms};
            #{} ->
                current
        end,
    rabbit_misc:rpc_call(
        NodeName, rabbitmq_stream_s3_history_cli, inspect, [VHost, Name, Selector], Timeout
    ).

banner([Name], #{vhost := VHost}) ->
    erlang:iolist_to_binary(
        io_lib:format("Inspecting the manifest root of stream ~ts in vhost ~ts ...", [Name, VHost])
    ).

output({ok, Root}, #{formatter := <<"json">>}) ->
    {ok, Root};
output({ok, Root}, _Opts) ->
    #{entries := Entries, epochs := Epochs, history := History} = Root,
    Summary = [
        kv("Key", maps:get(key, Root)),
        kv("Revision", maps:get(revision, Root)),
        kv("Epoch", maps:get(epoch, Root)),
        kv("Committed", maps:get(committed, Root)),
        kv(
            "Committed at",
            list_to_binary(
                calendar:system_time_to_rfc3339(maps:get(committed_at, Root), [
                    {unit, millisecond}, {offset, "Z"}
                ])
            )
        ),
        kv("Parent revision", maps:get(parent, Root)),
        kv("Installed by a reset", maps:get(reset, Root)),
        kv("First offset", maps:get(first_offset, Root)),
        kv("Next offset", maps:get(next_offset, Root)),
        kv("Total size", maps:get(total_size, Root)),
        kv("Epoch history", Epochs),
        kv("History", History)
    ],
    Header = io_lib:format("~-22s ~-11s ~-10s ~-12s ~s", ["offset", "kind", "uid", "size", "key"]),
    Rows = [
        io_lib:format("~-22b ~-11s ~-10s ~-12b ~ts", [O, atom_to_list(K), U, S, Key])
     || #{offset := O, kind := K, uid := U, size := S, key := Key} <- Entries
    ],
    {ok, erlang:iolist_to_binary(lists:join($\n, Summary ++ [<<>>, Header | Rows]))};
output({error, {not_found, _}}, _Opts) ->
    {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(), <<"Stream not found.">>};
output({error, Reason}, _Opts) ->
    {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(),
        erlang:iolist_to_binary(io_lib:format("~tp", [Reason]))}.

formatter() ->
    'Elixir.RabbitMQ.CLI.Formatters.String'.

kv(Label, Value) when is_binary(Value) ->
    io_lib:format("~s: ~ts", [Label, Value]);
kv(Label, Value) ->
    io_lib:format("~s: ~tp", [Label, Value]).

parse_time(At) ->
    Str = unicode:characters_to_list(At),
    try
        {ok, list_to_integer(Str)}
    catch
        error:badarg ->
            try
                {ok, calendar:rfc3339_to_system_time(Str, [{unit, millisecond}])}
            catch
                error:_ -> error
            end
    end.
