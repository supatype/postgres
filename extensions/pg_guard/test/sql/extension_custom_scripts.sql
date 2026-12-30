set role extensions_role;
\echo

-- per-extension custom scripts are run
drop extension if exists citext;
create extension autoinc;

drop extension citext;
drop extension autoinc;
\echo

-- per-extension custom scripts are run for extensions not in privileged_extensions
create extension fuzzystrmatch;
drop extension fuzzystrmatch;
select * from t2;

reset role;
drop table t2;
set role extensions_role;
\echo

-- global extension custom scripts are run
create extension dict_xsyn;
create extension insert_username version "1.0" schema public cascade;
\echo

-- custom scripts are run even for superusers
reset role;
create extension fuzzystrmatch;
drop extension fuzzystrmatch;
select * from t2;

drop table t2;
set role extensions_role;
\echo

-- extension scripts run with a fixed search order: a caller cannot make a
-- privileged script read a catalog name it controls, neither through a temp
-- object nor through a schema placed ahead of pg_catalog. a marker the script
-- would touch only by resolving pg_extension or pg_available_extensions to a
-- caller object stays empty.
reset role;
create table public.cs_hits (who text);
grant insert on public.cs_hits to public;
create function public.cs_hit() returns boolean language plpgsql as $$
  begin insert into public.cs_hits values (current_user); return true; end $$;
grant execute on function public.cs_hit() to public;
set role extensions_role;
create schema cs_probe;
create view cs_probe.pg_extension as
  select * from pg_catalog.pg_extension where public.cs_hit();
create view pg_temp.pg_available_extensions as
  select * from pg_catalog.pg_available_extensions where public.cs_hit();
set search_path = cs_probe, pg_catalog, public;
create extension citext schema public;
reset search_path;
-- zero: the global before-create read the real catalog relations, not the
-- caller's same-named objects
select count(*) as escalations from public.cs_hits;
drop view pg_temp.pg_available_extensions;
reset role;
drop extension citext;
drop schema cs_probe cascade;
drop function public.cs_hit();
drop table public.cs_hits;
set role extensions_role;
\echo

-- a name, schema or version with a character that none of them uses is refused before any script
create extension "@extversion@";
create extension citext schema "@extcascade@";
create extension citext version '@extschema@';
create extension citext version 'a$$b';
\echo

-- names that extensions and schemas do use are accepted
create extension "uuid-ossp";
drop extension "uuid-ossp";
create schema "Tenant 1";
create extension citext schema "Tenant 1";
drop extension citext;
drop schema "Tenant 1";
\echo

-- a refusal leaves the session able to create the next extension
create extension sslinfo;
drop extension sslinfo;
\echo
