grant usage on schema cron to postgres with grant option;
grant all on all functions in schema cron to postgres with grant option;

alter default privileges for user supatype_admin in schema cron grant all
    on sequences to postgres with grant option;
alter default privileges for user supatype_admin in schema cron grant all
    on tables to postgres with grant option;
alter default privileges for user supatype_admin in schema cron grant all
    on functions to postgres with grant option;

grant all privileges on all tables in schema cron to postgres with grant option;
revoke all on table cron.job from postgres;
grant select on table cron.job to postgres with grant option;
-- Only their owner adds triggers to the tables that pg_cron writes.
revoke trigger on table cron.job_run_details from postgres cascade;

-- Studio's SQL editor schedules jobs too. See 20261130150000_sql_editor_pg_cron.sql.
do $$
begin
  if exists (select from pg_catalog.pg_roles where rolname = 'supatype_sql_editor') then
    grant usage on schema cron to supatype_sql_editor;
  end if;
end $$;
