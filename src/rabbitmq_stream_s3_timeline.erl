%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_timeline).
-moduledoc """
Decides how the manifest follows the leader's timeline after a leader change.

The manifest is compared with the leader's local log by the rules
`osiris_log:truncate_to/4` applies to a replica's log, with the manifest in
the role of the replica's log. The manifest's chunks are `[first_offset,
next_offset)` and their timeline is the manifest's epoch history.

The decision is a pure function of the manifest, the leader's offset range and
the leader's `osiris_log:last_epoch_chunk_ids/2`.
""".

-include("include/rabbitmq_stream_s3.hrl").

-import_record(rabbitmq_stream_s3_manifest, [manifest]).

-export([reconcile/3, on_timeline/2]).

-export_type([decision/0]).

-type decision() ::
    %% The manifest's chunks are all on the leader's timeline.
    match
    %% The chunks up to and including this chunk are on the leader's
    %% timeline, and the chunks after it are not.
    | {truncate, rabbitmq_stream_s3:offset()}
    %% No chunk in the manifest is on the leader's timeline, or the manifest
    %% holds no chunk and its next offset is not known to be a chunk boundary
    %% on the leader's timeline. Tiering restarts from the leader's local
    %% floor.
    | reset.

-doc """
Decide how the manifest follows the leader's log.

`LeaderRange` and `LeaderEpochs` are the leader's local offset range, as
returned by `osiris_log:overview/1`, and its last chunk ID in each epoch, in
any order.

For a manifest that holds chunks, the result is the one `truncate_to/4` would
reach for a replica's log holding the same chunks, with one exception. When the
leader's log starts at the manifest's next offset, in the epoch of the
manifest's last chunk or a later one, the manifest matches. Osiris would reset
there, because the leader no longer holds the chunk that shows the overlap. But
the remote tier only holds committed chunks, which every later leader holds, so
the manifest is off the leader's timeline only after a quorum lost committed
data, and a reset would delete the whole remote history. Otherwise: the leader's epochs are
tried from the highest, and the first one whose last chunk is a manifest chunk
in the same epoch is the common point. A manifest that ends in the leader's
current epoch is a prefix of the leader's log, unless the leader's log no
longer reaches back to the manifest's last offset. If no epoch matches, the
manifest shares no chunk with the leader.

A manifest that holds no chunk has nothing to truncate. When it keeps the
history of the chunks retention or a reset removed, and the leader's log holds
the offset of the last of them, it matches if that chunk is on the leader's
timeline, since that chunk ends at the next offset. Otherwise it matches when
its next offset is the leader's first or next offset, which are chunk
boundaries on the leader's log, unless the leader's log starts in an epoch
older than the history's last. Otherwise its next offset may not be a chunk
boundary on the leader's timeline, and it resets.
""".
-spec reconcile(
    #manifest{},
    empty | {rabbitmq_stream_s3:offset(), rabbitmq_stream_s3:offset()},
    [{rabbitmq_stream_s3:epoch(), rabbitmq_stream_s3:offset()}]
) -> decision().
reconcile(
    #manifest{first_offset = F, next_offset = N, epochs = []}, LeaderRange, _LeaderEpochs
) when
    F =:= N
->
    at_boundary(N, LeaderRange);
reconcile(
    #manifest{first_offset = F, next_offset = N, epochs = Epochs}, LeaderRange, LeaderEpochs
) when
    F =:= N
->
    %% Retention emptied the manifest, or a reset kept the history of the chunks
    %% it discarded. The last of them ends at N.
    {LastE, LastChId} = lists:last(Epochs),
    case LeaderRange of
        {LeaderFirst, LeaderLast} when LastChId >= LeaderFirst, LastChId =< LeaderLast ->
            %% The leader holds that chunk's offset, so it decides.
            case on_timeline({LastE, LastChId}, lists:sort(LeaderEpochs)) of
                true -> match;
                false -> reset
            end;
        _ ->
            %% Nothing shows whether that chunk is on the leader's timeline, but
            %% a leader whose log starts in an older epoch is on another one.
            case lists:sort(LeaderEpochs) of
                [{E, _} | _] when E < LastE -> reset;
                _ -> at_boundary(N, LeaderRange)
            end
    end;
reconcile(#manifest{next_offset = N, epochs = Epochs} = Manifest, LeaderRange, LeaderEpochs) ->
    {LastE, _} = lists:last(Epochs),
    case {LeaderRange, lists:sort(LeaderEpochs)} of
        {{N, _}, [{E, _} | _]} when E >= LastE ->
            %% The leader's log starts right after the manifest, in the epoch
            %% of the manifest's last chunk or a later one. The leader no
            %% longer holds the chunk that would show the overlap, so Osiris
            %% would reset a replica's log here. The manifest only holds
            %% committed chunks, so it is on the leader's timeline unless a
            %% quorum lost committed data, and resetting it would discard the
            %% remote history.
            match;
        {_, Sorted} ->
            LeaderFirst =
                case LeaderRange of
                    empty -> 0;
                    {First, _} -> First
                end,
            common_point(Manifest, LeaderFirst, lists:reverse(Sorted))
    end.

%% Whether an empty manifest's next offset is a chunk boundary on the leader's
%% log: its first or next offset.
at_boundary(N, LeaderRange) ->
    case LeaderRange of
        empty when N =:= 0 -> match;
        {N, _} -> match;
        {_, LeaderLast} when N =:= LeaderLast + 1 -> match;
        _ -> reset
    end.

%% The clauses follow `truncate_to/4`. A leader's chunk in `[f, n)` is the
%% `found` case. A leader's chunk outside it is the `not_found` and
%% `end_of_log` case, which only matches when the manifest ends in the same
%% epoch below that chunk.
common_point(_Manifest, _LeaderFirst, []) ->
    reset;
common_point(
    #manifest{first_offset = F, next_offset = N, epochs = Epochs} = Manifest,
    LeaderFirst,
    [{E, ChId} | Rest]
) ->
    {LastE, LastChId} = lists:last(Epochs),
    case ChId >= F andalso ChId < N of
        true ->
            case epoch_of(ChId, Epochs) of
                E when ChId =:= LastChId -> match;
                E -> {truncate, ChId};
                _ -> common_point(Manifest, LeaderFirst, Rest)
            end;
        false when E =:= LastE andalso ChId > LastChId ->
            case N - 1 < LeaderFirst of
                true -> reset;
                false -> match
            end;
        false ->
            common_point(Manifest, LeaderFirst, Rest)
    end.

%% The epoch of the manifest chunk with this ID. An epoch has a single writer,
%% so when the leader's chunk is in the same epoch as the manifest's chunks
%% around its offset, it is the same chunk and a chunk boundary in the
%% manifest. An ID above the manifest's last chunk is in no epoch.
epoch_of(_ChId, []) ->
    undefined;
epoch_of(ChId, [{E, LastChId} | _]) when ChId =< LastChId ->
    E;
epoch_of(ChId, [_ | Rest]) ->
    epoch_of(ChId, Rest).

-doc """
Whether a chunk is on the timeline an epoch history describes: its epoch is in
the history, and its ID is at or below that epoch's last chunk ID and above the
previous epoch's.

The history may be a manifest's or a local log's
(`osiris_log:last_epoch_chunk_ids/2`). Its first epoch has no lower bound,
because chunks below the history's first offset are removed by retention, not
by a timeline change. A chunk in an epoch that retention removed entirely is
not on the timeline, because nothing left can show that it is.
""".
-spec on_timeline({rabbitmq_stream_s3:epoch(), rabbitmq_stream_s3:offset()}, [
    {rabbitmq_stream_s3:epoch(), rabbitmq_stream_s3:offset()}
]) ->
    boolean().
on_timeline({E, ChId}, Epochs) ->
    on_timeline(E, ChId, undefined, Epochs).

on_timeline(_E, _ChId, _Prev, []) ->
    false;
on_timeline(E, ChId, Prev, [{E, LastChId} | _]) ->
    ChId =< LastChId andalso (Prev =:= undefined orelse ChId > Prev);
on_timeline(E, ChId, _Prev, [{_, LastChId} | Rest]) ->
    on_timeline(E, ChId, LastChId, Rest).
