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
    %% New members must not call into a supervision tree that is gone.
    application:unset_env(osiris, log_hooks),
    case State of
        crashed ->
            %% Keep the plugin's reader: it serves reads at or above the local
            %% floor from the local log, and fails reads below it closed rather
            %% than letting Osiris move them up to the floor, past the data the
            %% remote tier holds.
            ok;
        _ ->
            %% Disabling the plugin unloads its modules, so Osiris must not
            %% call them.
            application:unset_env(osiris, log_reader)
    end,
    rabbitmq_stream_s3_prometheus_collector:deregister(),
    ok.
