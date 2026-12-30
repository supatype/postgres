-- dblink_connect_u opens a connection without asking for a password, so only a superuser may run it.
-- dblink revokes it from PUBLIC, but the default privileges of its schema also grant it by name.
do $$
declare
  _grant record;
begin
  for _grant in
    select p.oid::pg_catalog.regprocedure as fn, a.grantee
    from pg_catalog.pg_extension e
    join pg_catalog.pg_depend d
      on d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass and d.refobjid = e.oid
    join pg_catalog.pg_proc p
      on d.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass and p.oid = d.objid
    cross join lateral pg_catalog.aclexplode(p.proacl) a
    where e.extname = 'dblink' and p.proname = 'dblink_connect_u' and a.grantee <> p.proowner
  loop
    execute pg_catalog.format('revoke all on function %s from %s cascade', _grant.fn,
      case when _grant.grantee = 0 then 'public' else _grant.grantee::pg_catalog.regrole::text end);
  end loop;
end $$;
