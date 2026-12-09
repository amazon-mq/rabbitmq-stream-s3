%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_cth).
-moduledoc """
CT hook for rabbitmq_stream_s3 test suites.

Automatically sets up the FS backend, osiris data directory, and starts
the plugin application. The plugin's logs go to `stream_s3.log` in the
suite's `priv_dir`, and a peer's to `stream_s3.<node>.log`, because CT's log
capture drops events that carry a logger domain. Add to a suite with:

    -ct_hooks([rabbitmq_stream_s3_cth]).
""".

-include_lib("common_test/include/ct.hrl").

-define(LOG_HANDLER, stream_s3_file).

%% CT hook callbacks
-export([
    init/2,
    pre_init_per_suite/3,
    pre_init_per_testcase/4,
    post_end_per_suite/4
]).

%% Utility for multi-node tests
-export([setup_peer/1]).

init(_Id, _Opts) ->
    {ok, #{}}.

pre_init_per_suite(_SuiteName, Config, State) ->
    _ = application:ensure_all_started(logger),
    logger:set_handler_config(default, level, error),

    PrivDir = ?config(priv_dir, Config),
    ok = add_log_file(filename:join(PrivDir, "stream_s3.log")),

    %% FS backend for remote tier storage.
    application:set_env(rabbitmq_stream_s3, rabbitmq_stream_s3_api, rabbitmq_stream_s3_api_fs),
    RemoteDir = filename:join(PrivDir, "s3"),
    ok = filelib:ensure_path(RemoteDir),
    rabbitmq_stream_s3_api_fs:set_data_dir(RemoteDir),

    %% Khepri store for metadata (optimistic lock on manifest commits).
    {ok, _} = application:ensure_all_started(khepri),
    KhepriDir = filename:join(PrivDir, "khepri"),
    ok = filelib:ensure_path(KhepriDir),
    Default = ra_system:default_config(),
    RaSystemConfig = Default#{
        name => coordination,
        data_dir => KhepriDir,
        wal_data_dir => KhepriDir,
        names => ra_system:derive_names(coordination)
    },
    {ok, _} = ra_system:start(RaSystemConfig),
    {ok, _} = khepri:start(coordination, #{cluster_name => rabbitmq_metadata}),

    %% Osiris data directory.
    %% load(osiris) before set_env: osiris.app.src declares {data_dir, "/tmp/osiris"}
    %% which overwrites any set_env that precedes the load.
    OsirisDir = filename:join(PrivDir, "osiris"),
    ok = filelib:ensure_path(OsirisDir),
    application:load(osiris),
    application:set_env(osiris, data_dir, OsirisDir),
    application:set_env(osiris, replica_ip_address_family, inet),

    %% Start osiris and our supervisor directly.
    %% We cannot use ensure_all_started(rabbitmq_stream_s3) because that would
    %% pull in rabbit. The sup init handles all plugin setup (hooks, api, etc.).
    {ok, _} = application:ensure_all_started(osiris),
    {ok, SupPid} = rabbitmq_stream_s3_sup:start_link(),
    unlink(SupPid),

    {[{osiris_dir, OsirisDir}, {remote_dir, RemoteDir} | Config], State}.

%% Mark each test case in the log file, so its lines can be found.
pre_init_per_testcase(_SuiteName, TestCase, Config, State) ->
    logger:notice("=== test case ~p ===", [TestCase]),
    {Config, State}.

post_end_per_suite(_SuiteName, _Config, Return, State) ->
    _ = logger:remove_handler(?LOG_HANDLER),
    case whereis(rabbitmq_stream_s3_sup) of
        undefined -> ok;
        %% proc_lib:stop uses the sys protocol. Plain exit/2 from a CTH
        %% callback does not deliver the signal to the supervisor.
        Pid -> proc_lib:stop(Pid, shutdown, 5_000)
    end,
    _ = application:stop(osiris),
    ok = khepri:stop(rabbitmq_metadata),
    ok = ra_system:stop(coordination),
    {Return, State}.

-doc """
Set up a peer node with the plugin infrastructure for multi-node tests.

Starts osiris and the manifest cache on the peer. Returns `{Peer, Node}`.
The caller is responsible for stopping the peer with `peer:stop(Peer)`.
""".
-spec setup_peer(ct_suite:ct_config()) -> {pid(), node()}.
setup_peer(Config) ->
    PrivDir = ?config(priv_dir, Config),
    PeerDir = filename:join(PrivDir, "replica"),
    ok = filelib:ensure_path(PeerDir),

    PaArgs = lists:flatmap(fun(P) -> ["-pa", P] end, code:get_path()),
    {ok, Peer, Node} = peer:start(#{
        name => replica,
        args => PaArgs
    }),

    %% Configure env before starting the application.
    %% load(osiris) first: see comment in pre_init_per_suite/3.
    ok = erpc:call(Node, application, load, [osiris]),
    ok = erpc:call(Node, application, set_env, [osiris, data_dir, PeerDir]),
    ok = erpc:call(Node, application, set_env, [osiris, replica_ip_address_family, inet]),
    ok = erpc:call(Node, application, set_env, [
        rabbitmq_stream_s3, rabbitmq_stream_s3_api, rabbitmq_stream_s3_api_fs
    ]),
    ok = erpc:call(Node, rabbitmq_stream_s3_api_fs, set_data_dir, [?config(remote_dir, Config)]),

    LogFile = filename:join(PrivDir, "stream_s3." ++ atom_to_list(Node) ++ ".log"),
    ok = erpc:call(Node, fun() -> add_log_file(LogFile) end),

    %% Start osiris and our supervisor on the peer.
    {ok, _} = erpc:call(Node, application, ensure_all_started, [osiris]),
    {ok, _} = erpc:call(Node, fun() ->
        {ok, Pid} = rabbitmq_stream_s3_sup:start_link(),
        unlink(Pid),
        {ok, Pid}
    end),

    {Peer, Node}.

%% A file handler for every event at info and above, whatever its domain.
add_log_file(Path) ->
    ok = logger:set_primary_config(level, info),
    _ = logger:remove_handler(?LOG_HANDLER),
    logger:add_handler(?LOG_HANDLER, logger_std_h, #{
        level => info,
        config => #{file => Path},
        filters => [{progress, {fun logger_filters:progress/2, stop}}],
        formatter =>
            {logger_formatter, #{
                single_line => true,
                template => [time, " ", level, " ", pid, " ", mfa, ":", line, " ", msg, "\n"]
            }}
    }).
