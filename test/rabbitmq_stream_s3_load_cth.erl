%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_load_cth).
-moduledoc """
CT hook that loads every module of the plugin before a suite runs.

Building a native record that another module defines raises `badrecord`
while the defining module is not loaded: unlike a function call, it does not
load the module. A running broker loads every module of the plugin at boot,
when it reads their boot step attributes, but a test that builds a record
before calling into its module would fail. The Makefile adds this hook to
every suite, and runs `load_modules/0` before eunit.
""".

-export([init/2, load_modules/0]).

init(_Id, Opts) ->
    ok = load_modules(),
    {ok, Opts}.

-doc "Load every module of the plugin application.".
-spec load_modules() -> ok.
load_modules() ->
    case application:load(rabbitmq_stream_s3) of
        ok -> ok;
        {error, {already_loaded, rabbitmq_stream_s3}} -> ok
    end,
    {ok, Modules} = application:get_key(rabbitmq_stream_s3, modules),
    code:ensure_modules_loaded(Modules).
