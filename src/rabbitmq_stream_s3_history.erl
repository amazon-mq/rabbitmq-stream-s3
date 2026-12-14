%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

-module(rabbitmq_stream_s3_history).
-moduledoc """
The history of kept manifest roots (time travel).

When `stream_s3.manifest_history.grace_period` is set, the writer keeps every
root committed within the grace period instead of deleting the previous root
at each commit. A group object stays in use while any kept root references
it. Each root records the history of the kept roots in a
`#manifest_history{}`, and its `first` is the bound GC deletes group objects
below: every group in a root's tree starts at or after the root's first entry,
so a group below the lowest first entry of the kept roots is in no kept root's
tree.

Only the writer can compute the bound. It deletes old roots itself, so it knows
which are kept, and it follows the parent refs, so it can tell committed roots
from roots a deposed writer uploaded and never committed. A reset can install
a root that starts below every root before it, so the history records each
kept reset root, and the bound includes it until that root expires. See
`p/gc-history` for the model.
""".

-export_record([manifest_history]).
-import_record(rabbitmq_stream_s3, [manifest_ref]).
-import_record(rabbitmq_stream_s3_manifest, [entry, manifest]).

%% What a root records about the kept roots when old roots are kept for a grace
%% period (time travel).
-record #manifest_history{
    %% The lowest offset of the first entry of any root that was kept when this
    %% root was committed, this root included. GC deletes no group object below
    %% it, because every group in a root's tree starts at or after the root's
    %% first entry.
    first :: rabbitmq_stream_s3:offset(),
    %% The oldest kept root and the offset of its first entry.
    oldest :: #manifest_ref{},
    oldest_first :: rabbitmq_stream_s3:offset(),
    %% The kept roots that a reset installed, each with the offset of its first
    %% entry, oldest first. A reset can start below every root before it.
    resets = [] :: [{rabbitmq_stream_s3:offset(), #manifest_ref{}}]
}.

-export([
    first_entry/1,
    on_commit/4,
    expire/4,
    bound/1
]).

-doc """
The offset of the manifest's first entry: the first offset of the first
fragment or group in the root. An empty manifest has none, and its
`first_offset` stands in for it, because every entry appended later starts at
or after it.
""".
-spec first_entry(#manifest{}) -> rabbitmq_stream_s3:offset().
first_entry(#manifest{first_offset = FirstOffset, entries = Entries}) ->
    case rabbitmq_stream_s3_manifest:first_entry(Entries) of
        #entry{offset = Offset} -> Offset;
        undefined -> FirstOffset
    end.

-doc """
The history a root records when it is committed as `Self`, given the history
of the root it replaces and its own first entry. The first root committed with
a history is the oldest kept root. A root a reset installed is added to the
kept resets.
""".
-spec on_commit(
    #manifest_history{} | undefined, rabbitmq_stream_s3:offset(), #manifest_ref{}, boolean()
) -> #manifest_history{}.
on_commit(undefined, FirstEntry, Self, Reset) ->
    with_bound(
        #manifest_history{
            first = FirstEntry,
            oldest = Self,
            oldest_first = FirstEntry,
            resets = resets([], FirstEntry, Self, Reset)
        },
        FirstEntry
    );
on_commit(#manifest_history{resets = Resets0} = History, FirstEntry, Self, Reset) ->
    with_bound(
        History#manifest_history{resets = resets(Resets0, FirstEntry, Self, Reset)}, FirstEntry
    ).

-doc """
The history after the oldest kept roots expire. `Oldest` is the new oldest kept
root and `OldestFirst` its first entry, and `Expired` the refs of the roots
that expired. A reset whose root expired leaves the history. The bound only
rises: `FirstEntry` is the first entry of the current root.
""".
-spec expire(
    #manifest_history{},
    {#manifest_ref{}, rabbitmq_stream_s3:offset()},
    [#manifest_ref{}],
    rabbitmq_stream_s3:offset()
) -> #manifest_history{}.
expire(#manifest_history{resets = Resets0} = History, {Oldest, OldestFirst}, Expired, FirstEntry) ->
    Resets = [Reset || {_F, Ref} = Reset <- Resets0, not lists:member(Ref, Expired)],
    with_bound(
        History#manifest_history{oldest = Oldest, oldest_first = OldestFirst, resets = Resets},
        FirstEntry
    ).

-doc "The offset GC deletes no group object at or above.".
-spec bound(#manifest_history{}) -> rabbitmq_stream_s3:offset().
bound(#manifest_history{first = First}) ->
    First.

%% Internal

resets(Resets, FirstEntry, Self, true) -> Resets ++ [{FirstEntry, Self}];
resets(Resets, _FirstEntry, _Self, false) -> Resets.

%% The lowest first entry of the kept roots. Within one timeline a root's first
%% entry is at or after its parent's, so the kept roots after the oldest one and
%% after each kept reset start no lower than those.
with_bound(#manifest_history{oldest_first = OldestFirst, resets = Resets} = History, FirstEntry) ->
    History#manifest_history{
        first = lists:min([OldestFirst, FirstEntry | [F || {F, _Ref} <- Resets]])
    }.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

ref(Revision) -> #manifest_ref{revision = Revision, epoch = 1, uid = Revision}.

first_root_is_the_oldest_test() ->
    H = on_commit(undefined, 800, ref(1), false),
    ?assertEqual(ref(1), H#manifest_history.oldest),
    ?assertEqual(800, bound(H)).

bound_is_the_oldest_root_test() ->
    H0 = on_commit(undefined, 800, ref(1), false),
    H = on_commit(H0, 2000, ref(2), false),
    ?assertEqual(800, bound(H)).

reset_lowers_the_bound_until_it_expires_test() ->
    H0 = on_commit(undefined, 800, ref(1), false),
    H1 = on_commit(H0, 300, ref(2), true),
    ?assertEqual(300, bound(H1)),
    H2 = on_commit(H1, 600, ref(3), false),
    ?assertEqual(300, bound(H2)),
    %% Root 1 expires: the reset root is the oldest and still bounds.
    H3 = expire(H2, {ref(2), 300}, [ref(1)], 600),
    ?assertEqual(300, bound(H3)),
    %% The reset root expires too.
    H4 = expire(H3, {ref(3), 600}, [ref(2)], 600),
    ?assertEqual([], H4#manifest_history.resets),
    ?assertEqual(600, bound(H4)).

the_current_root_can_bound_test() ->
    H = on_commit(undefined, 800, ref(1), false),
    ?assertEqual(500, bound(on_commit(H, 500, ref(2), false))).

first_entry_test() ->
    ?assertEqual(700, first_entry(#manifest{first_offset = 700, next_offset = 700})),
    ?assertEqual(
        650,
        first_entry(#manifest{
            first_offset = 700,
            entries = rabbitmq_stream_s3_manifest:entries([
                #entry{
                    offset = 650, first_timestamp = 0, last_timestamp = 0, kind = group, uid = 1
                }
            ])
        })
    ).

-endif.
