#!/usr/bin/env escript
%% Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
%% SPDX-License-Identifier: Apache-2.0

%% Checks uses of native records defined in another module.
%%
%% The compiler does not check a native record that a module imports with
%% `-import_record' or names as `#Mod:Name{}': it resolves the definition at
%% runtime. A misspelled field then raises `badrecord' when the record is
%% built, or makes a pattern that never matches. This script reads the
%% abstract code of the given BEAM files and reports, for records defined in
%% one of them:
%%
%% * a record that its module does not export
%% * a field that the record does not define
%% * a construction that leaves a field without a default unset
%%
%% Usage: check_native_records.escript Dir|File.beam ...
%%
%% Exits with status 1 when it reports a problem.

-mode(compile).

main([]) ->
    io:format(standard_error, "usage: check_native_records.escript Dir|File.beam ...~n", []),
    halt(2);
main(Args) ->
    Modules = lists:filtermap(fun read_beam/1, lists:flatmap(fun beam_files/1, Args)),
    Defs = maps:from_list(lists:flatmap(fun definitions/1, Modules)),
    Problems = lists:flatmap(fun(M) -> check_module(M, Defs) end, Modules),
    [io:format(standard_error, "~ts:~b: ~ts~n", [File, Line, Msg]) || {File, Line, Msg} <- Problems],
    case Problems of
        [] -> halt(0);
        _ -> halt(1)
    end.

beam_files(Path) ->
    case filelib:is_dir(Path) of
        true -> filelib:wildcard(filename:join(Path, "*.beam"));
        false -> [Path]
    end.

read_beam(File) ->
    case beam_lib:chunks(File, [abstract_code]) of
        {ok, {Mod, [{abstract_code, {raw_abstract_v1, Forms}}]}} ->
            {true, {Mod, source_file(File, Forms), Forms}};
        _ ->
            false
    end.

source_file(_Beam, [{attribute, _, file, {Src, _}} | _]) when is_list(Src) -> Src;
source_file(Beam, _) -> Beam.

%% {{Mod, Name}, {Exported, #{Field => HasDefault}}} for each native record.
definitions({Mod, _File, Forms}) ->
    Exported = lists:append([Names || {attribute, _, export_record, Names} <- Forms]),
    [
        {{Mod, Name}, {lists:member(Name, Exported), maps:from_list([field_def(F) || F <- Fields])}}
     || {attribute, _, native_record, {Name, Fields}} <- Forms
    ].

field_def({typed_record_field, Field, _Type}) -> field_def(Field);
field_def({record_field, _, {atom, _, Name}}) -> {Name, false};
field_def({record_field, _, {atom, _, Name}, _Default}) -> {Name, true}.

check_module({Mod, File, Forms}, Defs) ->
    Imports = maps:from_list(
        [{Name, M} || {attribute, _, import_record, {M, Names}} <- Forms, Name <- Names]
    ),
    Ctx = #{mod => Mod, file => File, imports => Imports, defs => Defs},
    lists:flatmap(fun(Form) -> walk(Form, expr, Ctx) end, Forms).

%% Walks a form, tracking whether a term is in a pattern or an expression.
walk({clause, _, Pats, Guards, Body}, _Kind, Ctx) ->
    walk(Pats, pat, Ctx) ++ walk(Guards, expr, Ctx) ++ walk(Body, expr, Ctx);
walk({Match, _, P, E}, Kind, Ctx) when Match =:= match; Match =:= maybe_match ->
    walk(P, pat, Ctx) ++ walk(E, Kind, Ctx);
walk({Gen, _, P, E}, _Kind, Ctx) when
    Gen =:= generate;
    Gen =:= b_generate;
    Gen =:= m_generate;
    Gen =:= generate_strict;
    Gen =:= b_generate_strict;
    Gen =:= m_generate_strict
->
    walk(P, pat, Ctx) ++ walk(E, expr, Ctx);
walk({record, Anno, Name, Fields}, Kind, Ctx) when is_list(Fields) ->
    check_use(Anno, Name, Fields, Kind, Ctx) ++ walk(field_values(Fields), Kind, Ctx);
walk({record, Anno, Expr, Name, Fields}, Kind, Ctx) when is_list(Fields) ->
    walk(Expr, Kind, Ctx) ++ check_use(Anno, Name, Fields, update, Ctx) ++
        walk(field_values(Fields), Kind, Ctx);
walk({record_field, Anno, Expr, Name, {atom, _, _} = Field}, Kind, Ctx) ->
    walk(Expr, Kind, Ctx) ++ check_use(Anno, Name, [{record_field, Anno, Field, none}], access, Ctx);
walk({attribute, _, native_record, {_Name, Fields}}, _Kind, Ctx) ->
    walk([D || {record_field, _, _, D} <- [untyped(F) || F <- Fields]], expr, Ctx);
walk({attribute, _, _, _}, _Kind, _Ctx) ->
    [];
walk(T, Kind, Ctx) when is_tuple(T) ->
    walk(tuple_to_list(T), Kind, Ctx);
walk(L, Kind, Ctx) when is_list(L) ->
    lists:flatmap(fun(X) -> walk(X, Kind, Ctx) end, L);
walk(_, _Kind, _Ctx) ->
    [].

untyped({typed_record_field, Field, _Type}) -> Field;
untyped(Field) -> Field.

field_values(Fields) ->
    [V || {record_field, _, _, V} <- Fields].

check_use(Anno, Name, Fields, Kind, #{mod := Mod, imports := Imports, defs := Defs} = Ctx) ->
    Key =
        case Name of
            {M, N} -> {M, N};
            N when is_map_key(N, Imports) -> {map_get(N, Imports), N};
            N -> {Mod, N}
        end,
    case Defs of
        #{Key := Def} -> check_fields(Anno, Key, Def, Fields, Kind, Ctx);
        #{} -> []
    end.

check_fields(Anno, {DefMod, _Name} = Key, {Exported, FieldDefs}, Fields, Kind, #{mod := Mod} = Ctx) ->
    Given = [F || {record_field, _, {atom, _, F}, _} <- Fields],
    NotExported =
        [problem(Ctx, Anno, "record ~ts is not exported", [fmt(Key)]) || DefMod =/= Mod, not Exported],
    Unknown = [
        problem(Ctx, Anno, "record ~ts has no field ~ts", [fmt(Key), F])
     || F <- Given, not is_map_key(F, FieldDefs)
    ],
    Unset = [
        problem(Ctx, Anno, "construction of ~ts leaves field ~ts unset", [fmt(Key), F])
     || Kind =:= expr, F := false <- FieldDefs, not lists:member(F, Given)
    ],
    NotExported ++ Unknown ++ Unset.

fmt({M, N}) -> io_lib:format("#~ts:~ts{}", [M, N]).

problem(#{file := File}, Anno, Fmt, Args) ->
    {File, erl_anno:line(Anno), lists:flatten(io_lib:format(Fmt, Args))}.
