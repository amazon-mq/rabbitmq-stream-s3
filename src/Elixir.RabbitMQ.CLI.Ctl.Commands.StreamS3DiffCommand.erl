%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module('Elixir.RabbitMQ.CLI.Ctl.Commands.StreamS3DiffCommand').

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
    <<"Shows what changed in a stream's manifest root between two revisions">>.

help_section() ->
    {plugin, stream}.

validate([_Name, A, B], _Opts) ->
    case {revision(A), revision(B)} of
        {{ok, _}, {ok, _}} -> ok;
        _ -> {validation_failure, {bad_argument, <<"Revisions must be non-negative integers">>}}
    end;
validate(Args, _Opts) when length(Args) < 3 ->
    {validation_failure, not_enough_args};
validate(_, _Opts) ->
    {validation_failure, too_many_args}.

merge_defaults(Args, Opts) ->
    {Args, maps:merge(#{vhost => <<"/">>}, Opts)}.

usage() ->
    <<"stream_s3_diff <stream> <revision a> <revision b> [--vhost <vhost>]">>.

usage_additional() ->
    [
        [<<"<stream>">>, <<"The name of the stream.">>],
        [<<"<revision a>">>, <<"The earlier revision.">>],
        [<<"<revision b>">>, <<"The later revision.">>],
        [<<"--vhost <vhost>">>, <<"The virtual host of the stream.">>]
    ].

run([Name, A, B], #{node := NodeName, vhost := VHost, timeout := Timeout}) ->
    {ok, RevA} = revision(A),
    {ok, RevB} = revision(B),
    rabbit_misc:rpc_call(
        NodeName, rabbitmq_stream_s3_history_cli, diff, [VHost, Name, RevA, RevB], Timeout
    ).

banner([Name, A, B], #{vhost := VHost}) ->
    erlang:iolist_to_binary(
        io_lib:format(
            "Comparing revisions ~ts and ~ts of stream ~ts in vhost ~ts ...", [A, B, Name, VHost]
        )
    ).

output({ok, Diff}, #{formatter := <<"json">>}) ->
    {ok, Diff};
output({ok, #{changed := Changed, removed := Removed, added := Added}}, _Opts) ->
    Fields = [
        io_lib:format("~s: ~tp -> ~tp", [F, A, B])
     || #{field := F, a := A, b := B} <- Changed
    ],
    Entry = fun(Sign, #{offset := O, kind := K, uid := U, key := Key}) ->
        io_lib:format("~s ~b ~s ~s ~ts", [Sign, O, K, U, Key])
    end,
    Lines =
        Fields ++
            [Entry("-", E) || E <- Removed] ++
            [Entry("+", E) || E <- Added] ++
            [
                io_lib:format(
                    "~b field(s) changed, ~b root entries removed, ~b added. Groups are compared "
                    "by identity and not expanded.",
                    [length(Changed), length(Removed), length(Added)]
                )
            ],
    {ok, erlang:iolist_to_binary(lists:join($\n, Lines))};
output({error, {not_found, _}}, _Opts) ->
    {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(), <<"Stream not found.">>};
output({error, Reason}, _Opts) ->
    {error, 'Elixir.RabbitMQ.CLI.Core.ExitCodes':exit_software(),
        erlang:iolist_to_binary(io_lib:format("~tp", [Reason]))}.

formatter() ->
    'Elixir.RabbitMQ.CLI.Formatters.String'.

revision(Bin) ->
    try binary_to_integer(Bin) of
        N when N >= 0 -> {ok, N};
        _ -> error
    catch
        error:badarg -> error
    end.
