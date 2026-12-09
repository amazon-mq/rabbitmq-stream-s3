%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module('Elixir.RabbitMQ.CLI.Ctl.Commands.StreamS3HistoryCommand').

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
    [{limit, integer}].

aliases() ->
    [].

description() ->
    <<"Lists the kept manifest roots of a stream">>.

help_section() ->
    {plugin, stream}.

validate([], _Opts) ->
    {validation_failure, not_enough_args};
validate([_Name], #{limit := Limit}) when is_integer(Limit), Limit > 0 ->
    ok;
validate([_Name], #{limit := _}) ->
    {validation_failure, {bad_argument, <<"--limit must be a positive integer">>}};
validate([_Name], _Opts) ->
    ok;
validate(_, _Opts) ->
    {validation_failure, too_many_args}.

merge_defaults(Args, Opts) ->
    {Args, maps:merge(#{vhost => <<"/">>, limit => 50}, Opts)}.

usage() ->
    <<"stream_s3_history <stream> [--vhost <vhost>] [--limit <n>]">>.

usage_additional() ->
    [
        [<<"<stream>">>, <<"The name of the stream.">>],
        [<<"--vhost <vhost>">>, <<"The virtual host of the stream.">>],
        [<<"--limit <n>">>, <<"List the most recent n roots. Default: 50.">>]
    ].

run([Name], #{node := NodeName, vhost := VHost, limit := Limit, timeout := Timeout}) ->
    rabbit_misc:rpc_call(
        NodeName, rabbitmq_stream_s3_history_cli, history, [VHost, Name, Limit], Timeout
    ).

banner([Name], #{vhost := VHost}) ->
    erlang:iolist_to_binary(
        io_lib:format("Listing kept manifest roots of stream ~ts in vhost ~ts ...", [Name, VHost])
    ).

output({ok, Roots}, #{formatter := <<"json">>}) ->
    {ok, Roots};
output({ok, Roots}, _Opts) ->
    Header = io_lib:format(
        "~-10s ~-6s ~-9s ~-24s ~-10s ~-9s ~-14s ~-14s ~-14s ~s",
        [
            "revision",
            "epoch",
            "committed",
            "committed at",
            "parent",
            "reset",
            "first entry",
            "next offset",
            "history first",
            "entries"
        ]
    ),
    Lines = [row(R) || R <- Roots],
    {ok, erlang:iolist_to_binary(lists:join($\n, [Header | Lines]))};
output({error, {not_found, _}}, _Opts) ->
    {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(), <<"Stream not found.">>};
output({error, Reason}, _Opts) ->
    {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(),
        erlang:iolist_to_binary(io_lib:format("~tp", [Reason]))}.

formatter() ->
    'Elixir.RabbitMQ.CLI.Formatters.String'.

row(#{
    revision := Revision,
    epoch := Epoch,
    committed := Committed,
    committed_at := At,
    parent := Parent,
    reset := Reset,
    first_entry := FirstEntry,
    next_offset := Next,
    history_first := HistoryFirst,
    entries := Entries
}) ->
    io_lib:format(
        "~-10b ~-6b ~-9s ~-24s ~-10s ~-9s ~-14b ~-14b ~-14s ~b",
        [
            Revision,
            Epoch,
            atom_to_list(Committed),
            time(At),
            term(Parent),
            atom_to_list(Reset),
            FirstEntry,
            Next,
            term(HistoryFirst),
            Entries
        ]
    ).

time(Ms) ->
    calendar:system_time_to_rfc3339(Ms, [{unit, millisecond}, {offset, "Z"}]).

term(none) -> "-";
term(N) when is_integer(N) -> integer_to_list(N).
