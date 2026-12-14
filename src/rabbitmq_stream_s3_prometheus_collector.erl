%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_prometheus_collector).
-moduledoc """
Prometheus collector for the `rabbitmq_stream_s3` plugin.

The plugin maintains two kinds of seshat counter sets:

- Per-node counters (one ref per module, no per-stream label): the
  module's identity is carried by the `module` label. These are emitted
  on every endpoint.
- Per-stream counters (one ref per replica reader, labels include
  `vhost` and `queue`): folded into a labelless aggregate on the
  default `/metrics` endpoint and emitted with full labels on
  `/metrics/per-object`. Gauges are folded with the function named in
  `rabbitmq_stream_s3_replica_reader:gauge_aggregations/0`.

The two sets are distinguished in seshat output by the presence of the
`queue` label.
""".

-behaviour(prometheus_collector).

-export([
    register/0,
    deregister/0,
    deregister_cleanup/1,
    collect_mf/2
]).

-import(prometheus_model_helpers, [create_mf/4]).

-define(METRIC_NAME_PREFIX, <<"rabbitmq_stream_s3_">>).
-define(REGISTRY_PER_OBJECT, 'per-object').

%% Per-stream counter sets are detected by the presence of either of these
%% label keys. The collector folds them on the default endpoint and emits
%% them verbatim on the per-object endpoint.
-define(PER_STREAM_LABEL_KEYS, [<<"queue">>, queue]).

register() ->
    %% Default registry: emits aggregates only.
    ok = prometheus_registry:register_collector(?MODULE),
    %% Per-object registry: emits per-stream metrics with full labels in
    %% addition to the aggregates. rabbitmq_prometheus creates it when it
    %% starts, before this plugin, and a build that can disable that endpoint
    %% does not create it then. Registering a collector creates the registry,
    %% and rabbitmq_prometheus serves any registry that exists, so only join
    %% one that is there.
    case prometheus_registry:exists(?REGISTRY_PER_OBJECT) of
        true -> ok = prometheus_registry:register_collector(?REGISTRY_PER_OBJECT, ?MODULE);
        false -> ok
    end.

deregister() ->
    prometheus_registry:deregister_collector(?MODULE),
    try
        prometheus_registry:deregister_collector(?REGISTRY_PER_OBJECT, ?MODULE)
    catch
        _:_ -> ok
    end,
    ok.

deregister_cleanup(_) ->
    ok.

collect_mf(Registry, Callback) ->
    PerObject = (Registry =:= ?REGISTRY_PER_OBJECT),
    Seshat = seshat:format(rabbitmq_stream_s3, #{labels => as_binary}),
    Aggregations = maps:fold(
        fun(Name, Aggregation, Acc) -> Acc#{atom_to_binary(Name) => Aggregation} end,
        #{},
        rabbitmq_stream_s3_replica_reader:gauge_aggregations()
    ),
    emit_seshat(Seshat, PerObject, Aggregations, Callback),
    %% Histograms are not per-stream so they pass through unchanged.
    maps:foreach(
        fun(Name, #{type := Type, help := Help, values := Values}) ->
            Callback(
                create_mf(
                    <<(?METRIC_NAME_PREFIX)/binary, (atom_to_binary(Name))/binary>>,
                    Help,
                    Type,
                    Values
                )
            )
        end,
        rabbitmq_stream_s3_api:request_duration_prometheus_format()
    ).

%% ------------------------------------------------------------------
%% Internal
%% ------------------------------------------------------------------

%% seshat:format/2 returns a map keyed by metric name, where each value is
%% `#{type, help, values}`. `values` is a map of `Labels => Value` (Labels
%% is a binary like `<<"label1=\"x\",label2=\"y\"">>` when
%% `labels => as_binary` is requested).
%%
%% For each metric:
%% - On the per-object endpoint, emit per-stream values with their labels
%%   alongside any node-level entries. Both kinds pass through unchanged.
%% - On the default endpoint, behaviour depends on the metric type.
%%   Gauges fold per-stream values into a single labelless aggregate
%%   with the function from `Aggregations`, summing by default
%%   (entries without a queue label pass through unchanged). Counters
%%   drop per-stream entries entirely; the cluster-wide cumulative value
%%   appears via the node-level shadow counter (which has no queue label
%%   and is thus emitted unchanged). This preserves Prometheus
%%   monotonicity when streams are deleted: summing per-stream counters
%%   would drop on deletion and look like a counter reset.
emit_seshat(Seshat, PerObject, Aggregations, Callback) ->
    maps:foreach(
        fun(Name, #{type := Type, help := Help, values := Values}) ->
            Out =
                case {PerObject, Type} of
                    {true, _} ->
                        Values;
                    {false, gauge} ->
                        aggregate_per_stream(
                            Values, gauge, maps:get(Name, Aggregations, sum)
                        );
                    {false, counter} ->
                        aggregate_per_stream(Values, counter)
                end,
            Callback(
                create_mf(
                    <<(?METRIC_NAME_PREFIX)/binary, Name/binary>>,
                    Help,
                    Type,
                    Out
                )
            )
        end,
        Seshat
    ).

%% Gauge: fold per-stream entries into a labelless aggregate with the
%% given function, or drop them for `none`. Entries without a queue
%% label pass through unchanged.
aggregate_per_stream(Values, gauge, Aggregation) when is_map(Values) ->
    {PerStream, KeptValues} =
        maps:fold(
            fun(Labels, Value, {Acc, Kept}) ->
                case is_per_stream(Labels) of
                    true -> {[Value | Acc], Kept};
                    false -> {Acc, Kept#{Labels => Value}}
                end
            end,
            {[], #{}},
            Values
        ),
    case {PerStream, Aggregation} of
        {[], _} ->
            KeptValues;
        {_, none} ->
            KeptValues;
        _ ->
            KeptValues#{<<>> => fold_gauge(Aggregation, PerStream)}
    end.

fold_gauge(sum, Values) ->
    lists:sum(Values);
fold_gauge(max, Values) ->
    lists:max(Values);
fold_gauge(min_nonzero, Values) ->
    case [V || V <- Values, V /= 0] of
        [] -> 0;
        NonZero -> lists:min(NonZero)
    end.

%% Counter: drop per-stream entries entirely. The labelless aggregate
%% comes from the node-level shadow counter (which has no queue label
%% and so passes through). Summing per-stream counters would violate
%% Prometheus monotonicity when streams are deleted.
aggregate_per_stream(Values, counter) when is_map(Values) ->
    maps:filter(
        fun(Labels, _) -> not is_per_stream(Labels) end,
        Values
    ).

%% Labels arrive as a binary like `<<"module=\"...\",queue=\"...\",vhost=\"...\"">>`
%% when `labels => as_binary` is requested. Detect a per-stream label set
%% by the presence of `queue=`.
is_per_stream(Labels) when is_binary(Labels) ->
    binary:match(Labels, <<"queue=\"">>) =/= nomatch;
is_per_stream(_) ->
    false.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

%% Fixtures are floats because `seshat:format/2` emits every value as one,
%% zeros included; an integer fixture hides type-exact comparisons.
aggregate_per_stream_gauge_drops_per_stream_labels_test() ->
    Values = #{
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q1\",vhost=\"/\"">> => 5.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q2\",vhost=\"/\"">> => 7.0
    },
    ?assertEqual(#{<<>> => 12.0}, aggregate_per_stream(Values, gauge, sum)).

aggregate_per_stream_gauge_keeps_aggregates_test() ->
    Values = #{<<"module=\"rabbitmq_stream_s3_governor\"">> => 42.0},
    ?assertEqual(
        #{<<"module=\"rabbitmq_stream_s3_governor\"">> => 42.0},
        aggregate_per_stream(Values, gauge, sum)
    ).

aggregate_per_stream_gauge_mixed_test() ->
    Values = #{
        <<"module=\"rabbitmq_stream_s3_governor\"">> => 100.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q1\",vhost=\"/\"">> => 5.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q2\",vhost=\"/\"">> => 7.0
    },
    Out = aggregate_per_stream(Values, gauge, sum),
    %% Aggregate carries empty label, kept values keep their original labels.
    ?assertEqual(2, map_size(Out)),
    ?assertEqual(100.0, maps:get(<<"module=\"rabbitmq_stream_s3_governor\"">>, Out)),
    ?assertEqual(12.0, maps:get(<<>>, Out)).

aggregate_per_stream_gauge_max_test() ->
    Values = #{
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q1\",vhost=\"/\"">> => 5.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q2\",vhost=\"/\"">> => 7.0
    },
    ?assertEqual(#{<<>> => 7.0}, aggregate_per_stream(Values, gauge, max)).

aggregate_per_stream_gauge_min_nonzero_test() ->
    Values = #{
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q1\",vhost=\"/\"">> => 0.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q2\",vhost=\"/\"">> => 7.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q3\",vhost=\"/\"">> => 5.0
    },
    ?assertEqual(#{<<>> => 5.0}, aggregate_per_stream(Values, gauge, min_nonzero)),
    AllZero = #{
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q1\",vhost=\"/\"">> => 0.0
    },
    #{<<>> := Zero} = aggregate_per_stream(AllZero, gauge, min_nonzero),
    ?assert(Zero == 0).

aggregate_per_stream_gauge_none_test() ->
    Values = #{
        <<"module=\"rabbitmq_stream_s3_governor\"">> => 100.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q1\",vhost=\"/\"">> => 5.0
    },
    ?assertEqual(
        #{<<"module=\"rabbitmq_stream_s3_governor\"">> => 100.0},
        aggregate_per_stream(Values, gauge, none)
    ).

aggregate_per_stream_counter_drops_per_stream_test() ->
    %% Counters: per-stream entries are dropped entirely. The labelless
    %% aggregate comes from the node-level shadow (no queue label).
    Values = #{
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q1\",vhost=\"/\"">> => 5.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q2\",vhost=\"/\"">> => 7.0
    },
    ?assertEqual(#{}, aggregate_per_stream(Values, counter)).

aggregate_per_stream_counter_keeps_node_level_test() ->
    %% Node-level shadow has no queue label and passes through unchanged.
    Values = #{<<"module=\"rabbitmq_stream_s3_replica_reader\"">> => 12.0},
    ?assertEqual(
        #{<<"module=\"rabbitmq_stream_s3_replica_reader\"">> => 12.0},
        aggregate_per_stream(Values, counter)
    ).

aggregate_per_stream_counter_mixed_test() ->
    Values = #{
        <<"module=\"rabbitmq_stream_s3_governor\"">> => 100.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\"">> => 12.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q1\",vhost=\"/\"">> => 5.0,
        <<"module=\"rabbitmq_stream_s3_replica_reader\",queue=\"q2\",vhost=\"/\"">> => 7.0
    },
    Out = aggregate_per_stream(Values, counter),
    %% Per-stream entries dropped, two node-level entries pass through.
    ?assertEqual(2, map_size(Out)),
    ?assertEqual(100.0, maps:get(<<"module=\"rabbitmq_stream_s3_governor\"">>, Out)),
    ?assertEqual(12.0, maps:get(<<"module=\"rabbitmq_stream_s3_replica_reader\"">>, Out)).

register_test_() ->
    {setup,
        fun() ->
            %% A fresh prometheus app, so no registry exists that the cases
            %% did not create.
            {ok, Apps} = application:ensure_all_started(prometheus),
            true = lists:member(prometheus, Apps),
            Apps
        end,
        fun(Apps) ->
            [application:stop(App) || App <- lists:reverse(Apps)]
        end,
        fun(_) ->
            [
                {"a disabled per-object endpoint stays disabled", fun() ->
                    ?assertNot(prometheus_registry:exists(?REGISTRY_PER_OBJECT)),
                    ok = register(),
                    ?assert(lists:member(?MODULE, prometheus_registry:collectors(default))),
                    ?assertNot(prometheus_registry:exists(?REGISTRY_PER_OBJECT)),
                    ok = deregister()
                end},
                {"an enabled per-object endpoint gets the collector", fun() ->
                    ok = prometheus_registry:register_collector(
                        ?REGISTRY_PER_OBJECT, prometheus_vm_memory_collector
                    ),
                    ok = register(),
                    ?assert(
                        lists:member(?MODULE, prometheus_registry:collectors(?REGISTRY_PER_OBJECT))
                    ),
                    ok = deregister(),
                    ok = prometheus_registry:deregister_collector(
                        ?REGISTRY_PER_OBJECT, prometheus_vm_memory_collector
                    )
                end}
            ]
        end}.

is_per_stream_test() ->
    ?assert(is_per_stream(<<"queue=\"foo\"">>)),
    ?assert(is_per_stream(<<"module=\"x\",queue=\"foo\",vhost=\"/\"">>)),
    ?assertNot(is_per_stream(<<"module=\"x\"">>)),
    ?assertNot(is_per_stream(<<>>)).

-endif.
