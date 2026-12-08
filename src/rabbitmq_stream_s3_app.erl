%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_app).

-behaviour(application).
-export([start/2, prep_stop/1, stop/1]).

start(_Type, _StartArgs) ->
    case rabbitmq_stream_s3_sup:start_link() of
        {ok, Pid} ->
            rabbitmq_stream_s3_hooks:discover(),
            {ok, Pid};
        Error ->
            Error
    end.

%% An orderly stop calls this while the top supervisor is still running. When
%% the supervisor exits on its own, this is called after it is gone.
prep_stop(_State) ->
    case whereis(rabbitmq_stream_s3_sup) of
        undefined -> crashed;
        _ -> stopping
    end.

stop(State) ->
    %% New members must not call into a supervision tree that is gone. After a
    %% crash, keep the plugin's reader: it serves reads at or above the local
    %% floor from the local log, and fails reads below it closed rather than
    %% letting Osiris move them up to the floor, past the data the remote tier
    %% holds. Disabling the plugin unloads its modules, so then Osiris must not
    %% call the reader either.
    Keys =
        case State of
            crashed -> [log_hooks];
            _ -> [log_hooks, log_reader]
        end,
    %% An orderly stop runs this while the application controller waits for
    %% the application to stop, so a call to the controller from here, such as
    %% application:unset_env/2, times out and the rest of this function never
    %% runs. A separate process's calls are served once the stop completes,
    %% before RabbitMQ unloads the plugin's modules. The application master
    %% kills the processes whose group leader it is when it exits, so the
    %% process leaves the application's group first.
    Pid = spawn(fun() ->
        receive
            go -> ok
        end,
        [application:unset_env(osiris, Key, [{timeout, infinity}]) || Key <- Keys]
    end),
    true = group_leader(whereis(user), Pid),
    Pid ! go,
    rabbitmq_stream_s3_prometheus_collector:deregister(),
    ok.
