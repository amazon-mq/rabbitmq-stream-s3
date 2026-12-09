%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module('Elixir.RabbitMQ.CLI.Ctl.Commands.StreamS3VerifyCommand').

-behaviour('Elixir.RabbitMQ.CLI.CommandBehaviour').

-export([
    scopes/0,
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

description() ->
    <<"Checks that every object a stream's manifest references is in the remote tier">>.

help_section() ->
    {plugin, stream}.

validate([_Name], _Opts) ->
    ok;
validate([], _Opts) ->
    {validation_failure, not_enough_args};
validate(_, _Opts) ->
    {validation_failure, too_many_args}.

merge_defaults(Args, Opts) ->
    {Args, maps:merge(#{vhost => <<"/">>}, Opts)}.

usage() ->
    <<"stream_s3_verify <stream> [--vhost <vhost>]">>.

usage_additional() ->
    [
        [<<"<stream>">>, <<"The name of the stream.">>],
        [<<"--vhost <vhost>">>, <<"The virtual host of the stream.">>]
    ].

run([Name], #{node := NodeName, vhost := VHost, timeout := Timeout}) ->
    rabbit_misc:rpc_call(NodeName, rabbitmq_stream_s3_verify, verify, [VHost, Name], Timeout).

banner([Name], #{vhost := VHost}) ->
    erlang:iolist_to_binary(
        io_lib:format("Verifying the remote tier of stream ~ts in vhost ~ts ...", [Name, VHost])
    ).

output({ok, Report}, #{formatter := <<"json">>}) ->
    {ok, Report};
output({ok, #{missing := Missing} = Report}, _Opts) ->
    #{
        revision := Revision,
        epoch := Epoch,
        first_offset := First,
        next_offset := Next,
        referenced := Referenced,
        listed := Listed,
        unreferenced_count := UnreferencedCount,
        unreferenced := Unreferenced,
        history := History
    } = Report,
    Lines =
        [
            io_lib:format(
                "Root at revision ~b (epoch ~b) covering [~b, ~b): ~b objects referenced, "
                "~b listed",
                [Revision, Epoch, First, Next, Referenced, Listed]
            )
        ] ++
            [io_lib:format("missing: ~ts", [K]) || K <- Missing] ++
            [io_lib:format("unreferenced: ~ts", [K]) || K <- Unreferenced] ++
            [
                io_lib:format(
                    "~b missing, ~b not referenced by the current root~ts",
                    [
                        length(Missing),
                        UnreferencedCount,
                        case History of
                            true -> " (kept roots may reference them)";
                            false -> ""
                        end
                    ]
                )
            ],
    Text = erlang:iolist_to_binary(lists:join($\n, Lines)),
    case Missing of
        [] -> {ok, Text};
        _ -> {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(), Text}
    end;
output({error, {not_found, _}}, _Opts) ->
    {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(), <<"Stream not found.">>};
output({error, Reason}, _Opts) ->
    {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(),
        erlang:iolist_to_binary(io_lib:format("~tp", [Reason]))}.

formatter() ->
    'Elixir.RabbitMQ.CLI.Formatters.String'.
