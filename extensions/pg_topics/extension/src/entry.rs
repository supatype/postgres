//! The share group functions judge the caller by `current_user` at the call, and then work with the
//! rights of the extension owner.
//!
//! A SECURITY DEFINER function cannot do that alone: inside it, `current_user` is already its owner.
//! So each one is a pair. Every role may call `topic.<name>`, whose body is `share_entry`. It is
//! SECURITY INVOKER, so it still sees who calls. It calls `topic.<name>_as`, which is SECURITY
//! DEFINER, and gives it that role as an argument before the caller's own. A caller cannot forge the
//! role: no argument of `topic.<name>` carries it, and EXECUTE on `topic.<name>_as` is revoked from
//! PUBLIC. `share_entry` can call it because PostgreSQL checks EXECUTE where a query names a
//! function, and this call goes through no query.
//!
//! PostgreSQL itself changes the user for `topic.<name>_as` and changes it back, also when an error
//! ends the call or a subtransaction. Nothing here sets the user or keeps a role between calls.

use std::ffi::{c_char, CStr};
use std::mem::size_of;

use pgrx::prelude::*;

/// Tells PostgreSQL that `share_entry` has the version 1 calling convention.
#[no_mangle]
pub extern "C" fn pg_finfo_share_entry() -> &'static pg_sys::Pg_finfo_record {
    const V1: pg_sys::Pg_finfo_record = pg_sys::Pg_finfo_record { api_version: 1 };
    &V1
}

/// The body of each `topic.<name>` that has a pair `topic.<name>_as`. It passes the arguments and
/// the result on as they are, a set of rows too.
#[no_mangle]
#[pg_guard]
pub unsafe extern "C-unwind" fn share_entry(fcinfo: pg_sys::FunctionCallInfo) -> pg_sys::Datum {
    let entry = (*(*fcinfo).flinfo).fn_oid;
    if pg_sys::InSecurityRestrictedOperation() {
        let name = CStr::from_ptr(pg_sys::get_func_name(entry)).to_string_lossy();
        error!("topic.{name}: refused inside a security-restricted operation");
    }
    let nargs = (*fcinfo).nargs as usize;
    let pair = pair_call(pair_of(entry), nargs + 1);
    (*pair).resultinfo = (*fcinfo).resultinfo;
    (*pair).fncollation = (*fcinfo).fncollation;
    let args = (*pair).args.as_mut_ptr();
    (*args).value = current_user();
    std::ptr::copy_nonoverlapping((*fcinfo).args.as_ptr(), args.add(1), nargs);
    let Some(call) = (*(*pair).flinfo).fn_addr else {
        error!("topic: function {} has no body", entry.to_u32());
    };
    let result = pg_sys::ffi::pg_guard_ffi_boundary(|| call(pair));
    (*fcinfo).isnull = (*pair).isnull;
    result
}

/// `current_user` as a datum of type `name`.
unsafe fn current_user() -> pg_sys::Datum {
    let name = pg_sys::palloc0(size_of::<pg_sys::NameData>()).cast::<pg_sys::NameData>();
    pg_sys::namestrcpy(name, pg_sys::GetUserNameFromId(pg_sys::GetUserId(), false));
    pg_sys::Datum::from(name)
}

/// The function in the schema of `entry` with its name and `_as`, which takes a `name` and then the
/// arguments of `entry`. An error when there is none.
unsafe fn pair_of(entry: pg_sys::Oid) -> pg_sys::Oid {
    let mut types = std::ptr::null_mut();
    let mut nargs = 0;
    pg_sys::get_func_signature(entry, &mut types, &mut nargs);
    let mut pair_types = vec![pg_sys::NAMEOID];
    pair_types.extend((0..nargs as usize).map(|i| *types.add(i)));
    let schema = pg_sys::get_namespace_name(pg_sys::get_func_namespace(entry));
    let name = pg_sys::psprintf(c"%s_as".as_ptr(), pg_sys::get_func_name(entry));
    let path = [schema, name]
        .into_iter()
        .fold(std::ptr::null_mut(), |list, part: *mut c_char| {
            pg_sys::lappend(list, pg_sys::makeString(part).cast())
        });
    pg_sys::LookupFuncName(path, nargs + 1, pair_types.as_ptr(), false)
}

/// The frame of a call of `function` with `nargs` arguments, all zero until the caller fills them.
unsafe fn pair_call(function: pg_sys::Oid, nargs: usize) -> pg_sys::FunctionCallInfo {
    let flinfo = pg_sys::palloc0(size_of::<pg_sys::FmgrInfo>()).cast::<pg_sys::FmgrInfo>();
    pg_sys::fmgr_info_cxt(function, flinfo, pg_sys::CurrentMemoryContext);
    let size =
        size_of::<pg_sys::FunctionCallInfoBaseData>() + nargs * size_of::<pg_sys::NullableDatum>();
    let call = pg_sys::palloc0(size).cast::<pg_sys::FunctionCallInfoBaseData>();
    (*call).flinfo = flinfo;
    (*call).nargs = nargs as i16;
    call
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use crate::share::tests::{
        consumer_group, held, one_as, record_states, retention, rows, run_as, tenant_queue,
    };
    use crate::tests::{error_of, one, tenant};
    use pgrx::prelude::*;

    /// The role `pgt_none`, which has no rights, and `public.as_<owner>(sql)`, a definer function of
    /// each of `owners` that returns the first column of `sql` as text.
    fn definers(owners: &[&str]) {
        Spi::run("CREATE ROLE pgt_none").unwrap();
        for owner in owners {
            Spi::run(&format!(
                "CREATE FUNCTION public.as_{owner}(q text) RETURNS text LANGUAGE plpgsql SECURITY DEFINER
                     SET search_path = '' AS $$ DECLARE r text; BEGIN EXECUTE q INTO r; RETURN r; END $$;
                 ALTER FUNCTION public.as_{owner}(text) OWNER TO {owner}"
            ))
            .unwrap();
        }
    }

    /// `sql` run by the definer function of `owner`, which `role` calls.
    fn through(owner: &str, role: &str, sql: &str) -> Option<String> {
        one_as(role, &format!("SELECT public.as_{owner}($q${sql}$q$)"))
    }

    /// The SQLSTATE and message of `sql` run as `role`, or `ok`.
    fn outcome(role: &str, sql: &str) -> String {
        Spi::run(
            "CREATE OR REPLACE FUNCTION public.outcome(q text) RETURNS text LANGUAGE plpgsql AS $$
             BEGIN EXECUTE q; RETURN 'ok'; EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ' ' || SQLERRM; END $$",
        )
        .unwrap();
        one_as(role, &format!("SELECT public.outcome($o${sql}$o$)")).unwrap()
    }

    const ACQUIRE: &str = "SELECT string_agg(log_offset::text, ',' ORDER BY log_offset)
                           FROM topic.share_acquire('pgt_g.j_q', 'jobs', 'm', 10)";

    #[pg_test]
    fn entry_definer_function_of_the_group_owner_serves_a_role_with_no_rights() {
        tenant_queue(4);
        definers(&["pgt_g"]);
        let call = |sql: &str| through("pgt_g", "pgt_none", sql);
        assert_eq!(call(ACQUIRE), Some("0,1,2,3".into()));
        let acks = "SELECT count(*) FROM topic.share_ack('pgt_g.j_q', 'jobs', 'm',
            '[{\"band\":0,\"offset\":0,\"kind\":\"accept\"}, {\"band\":0,\"offset\":1,\"kind\":\"reject\"},
              {\"band\":0,\"offset\":2,\"kind\":\"reject\"}]')";
        assert_eq!(call(acks), Some("0".into()));
        let lag = "SELECT available || '/' || acquired || '/' || dead FROM topic.share_lag('pgt_g.j_q', 'jobs')";
        assert_eq!(call(lag), Some("0/1/2".into()));
        let release = "SELECT topic.share_release_member('jobs', 'm')";
        assert_eq!(call(release), Some("1".into()));
        call("SELECT topic.share_requeue('pgt_g.j_q', 'jobs', 0, 1)");
        assert_eq!(rows("share_dead"), 1);
        let delete = "SELECT topic.share_dead_delete('pgt_g.j_q', 'jobs', 0, ARRAY[2])";
        assert_eq!(call(delete), Some("1".into()));
        assert_eq!(rows("share_dead"), 0);
        assert_eq!(one::<i64>("SELECT count(*) FROM pgt_g.j_q"), Some(5));
    }

    #[pg_test]
    fn entry_definer_function_manages_the_groups_of_its_owner() {
        tenant_queue(1);
        definers(&["pgt_g"]);
        let call = |sql: &str| through("pgt_g", "pgt_none", sql);
        call("SELECT topic.create_share_group('mail')");
        assert_eq!(
            one::<String>(
                "SELECT owner_role::text FROM topic.share_groups WHERE group_name = 'mail'"
            ),
            Some("pgt_g".into())
        );
        call("SELECT topic.set_share_max_in_flight('mail', 7)");
        call("SELECT topic.set_share_max_hold('mail', '3 days')");
        call("SELECT topic.set_share_settings('mail', delivery_limit => 9)");
        call("SELECT topic.set_share_hold_limit('pgt_g.j_q', '2 days')");
        assert_eq!(
            one::<String>(
                "SELECT max_in_flight || '/' || max_hold || '/' || delivery_limit || '/' || max_share_hold
                 FROM topic.share_groups, topic.topic_config WHERE group_name = 'mail'"
            ),
            Some("7/3 days/9/2 days".into())
        );
        call("SELECT count(*) FROM topic.share_acquire('pgt_g.j_q', 'mail', 'm', 0)");
        call("SELECT topic.unbind_share_group('pgt_g.j_q', 'mail')");
        call("SELECT topic.drop_share_group('mail')");
        assert_eq!(rows("share_groups"), 1);
    }

    #[pg_test]
    fn entry_definer_function_without_rights_is_refused_whoever_calls_it() {
        tenant_queue(1);
        tenant("pgt_other");
        definers(&["pgt_other"]);
        for role in ["pgt_g", "pgt_none"] {
            for call in public_calls() {
                let got = outcome(role, &format!("SELECT public.as_pgt_other($q${call}$q$)"));
                assert!(got.starts_with("42501 "), "{role}: {call}: {got}");
            }
        }
        assert_eq!([rows("share_groups"), rows("share_records")], [1, 0]);
    }

    /// The functions of schema topic that every role may call on a share group, from the catalog, each
    /// as a call on the group `jobs` and the topic `pgt_g.j_q`. Three are left out: any role may create
    /// a group of its own, and the other two only answer a question about their arguments.
    fn public_calls() -> Vec<String> {
        let calls = one::<Vec<String>>(
            "SELECT array_agg(format('SELECT * FROM topic.%I(%s)', p.proname, a.args) ORDER BY p.proname)
             FROM pg_proc p CROSS JOIN LATERAL (
                 SELECT string_agg(coalesce(CASE p.proargnames[i]
                            WHEN 'topic' THEN '''pgt_g.j_q''' WHEN 'group_name' THEN '''jobs'''
                            WHEN 'member_id' THEN '''m''' WHEN 'acks' THEN '''[]''' END,
                        CASE p.proargtypes[i - 1]::regtype::text
                            WHEN 'integer' THEN '1' WHEN 'bigint' THEN '1' WHEN 'interval' THEN '''1 hour'''
                            WHEN 'bigint[]' THEN '''{0}''' WHEN 'smallint[]' THEN '''{0}''' END, 'NULL'), ', ' ORDER BY i) AS args
                 FROM generate_series(1, p.pronargs) i) a
             WHERE p.pronamespace = 'topic'::regnamespace AND p.proname LIKE '%share%'
               AND has_function_privilege('pgt_none', p.oid, 'EXECUTE')
               AND p.proname NOT IN ('create_share_group', 'share_group_name', 'reads_share_dead')",
        )
        .unwrap();
        let listed = |name: &str| calls.iter().any(|sql| sql.contains(name));
        assert!(
            listed("topic.share_claim(") && listed("topic.drop_share_group("),
            "{calls:?}"
        );
        calls
    }

    #[pg_test]
    fn entry_refuses_a_direct_call_of_a_role_with_no_rights() {
        tenant_queue(1);
        definers(&["pgt_g"]);
        through("pgt_g", "pgt_none", ACQUIRE);
        for call in public_calls() {
            let got = outcome("pgt_none", &call);
            assert!(got.starts_with("42501 "), "{call}: {got}");
            assert!(!got.contains("permission denied for"), "{call}: {got}");
        }
        assert_eq!([rows("share_groups"), rows("share_records")], [1, 1]);
    }

    #[pg_test]
    fn entry_internals_cannot_be_called() {
        Spi::run("CREATE ROLE pgt_none").unwrap();
        let unguarded = one::<String>(
            "SELECT string_agg(p.oid::regprocedure::text, ', ')
             FROM pg_proc p LEFT JOIN pg_proc i ON i.pronamespace = p.pronamespace AND i.proname = p.proname || '_as'
             WHERE p.pronamespace = 'topic'::regnamespace AND p.prosrc = 'share_entry'
               AND (i.oid IS NULL OR NOT i.prosecdef OR i.proargnames[1] <> 'who' OR p.prosecdef
                    -- share_entry hands the result back as it is, so both must declare the same one.
                    OR pg_get_function_result(i.oid) <> pg_get_function_result(p.oid)
                    OR has_function_privilege('pgt_none', i.oid, 'EXECUTE'))",
        );
        assert_eq!(unguarded, None);
        // Every function that takes a role to judge by. The two that every role may call answer
        // yes or no, and row level security policies call them.
        let takes_role = one::<String>(
            "SELECT string_agg(p.proname, ',' ORDER BY p.proname) FROM pg_proc p
             WHERE p.pronamespace = 'topic'::regnamespace AND 'who' = ANY (p.proargnames)
               AND has_function_privilege('pgt_none', p.oid, 'EXECUTE')",
        );
        assert_eq!(takes_role, Some("has_topic_owner,may_consume".into()));
        // A subquery, because the planner answers a strict function of a plain NULL without a call.
        let internals = one::<Vec<String>>(
            "SELECT array_agg(format('SELECT topic.%I(%s)', p.proname,
                 (SELECT string_agg(format('(SELECT NULL::%s)', t::regtype), ', ' ORDER BY n) FROM unnest(p.proargtypes::oid[]) WITH ORDINALITY u(t, n))))
             FROM pg_proc p WHERE p.pronamespace = 'topic'::regnamespace AND p.prokind = 'f'
               AND p.prorettype NOT IN ('trigger'::regtype, 'event_trigger'::regtype)
               AND NOT has_function_privilege('pgt_none', p.oid, 'EXECUTE')",
        )
        .unwrap();
        assert!(internals.iter().any(|sql| sql.contains("share_claim_as")));
        for sql in internals {
            let got = outcome("pgt_none", &sql);
            assert!(
                got.starts_with("42501 permission denied for function"),
                "{sql}: {got}"
            );
        }
    }

    #[pg_test]
    fn entry_keeps_the_user_after_an_error() {
        tenant_queue(1);
        definers(&["pgt_g"]);
        Spi::run(
            "CREATE FUNCTION public.users(q text) RETURNS text LANGUAGE plpgsql AS $$
             DECLARE before text := current_user; failed text := 'no error';
             BEGIN
                 BEGIN EXECUTE q; EXCEPTION WHEN OTHERS THEN failed := SQLSTATE || ' ' || current_user; END;
                 RETURN before || ' ' || failed || ' ' || current_user;
             END $$",
        )
        .unwrap();
        // Refused by the access check, by an argument check after it, and by a constraint.
        for (sql, state) in [
            ("SELECT topic.drop_share_group('none')", "42704"),
            (
                "SELECT * FROM topic.share_claim('pgt_g.j_q', 'jobs', '', 1)",
                "22023",
            ),
            (
                "SELECT * FROM topic.share_ack('pgt_g.j_q', 'jobs', 'm', '{}')",
                "22023",
            ),
            ("SELECT topic.set_share_max_in_flight('jobs', 0)", "23514"),
        ] {
            let users = format!("SELECT public.users($u${sql}$u$)");
            assert_eq!(
                through("pgt_g", "pgt_none", &users),
                Some(format!("pgt_g {state} pgt_g pgt_g")),
                "{sql}"
            );
            let direct = format!(
                "SELECT current_user || ' ' || public.users($u${sql}$u$) || ' ' || current_user"
            );
            let got = one_as::<String>("pgt_g", &direct);
            assert_eq!(got, Some(format!("pgt_g pgt_g {state} pgt_g pgt_g pgt_g")));
        }
        let after = "SELECT count(*) || ' ' || current_user FROM topic.share_acquire('pgt_g.j_q', 'jobs', 'm')";
        assert_eq!(through("pgt_g", "pgt_none", after), Some("1 pgt_g".into()));
    }

    #[pg_test]
    fn entry_is_refused_in_a_security_restricted_operation() {
        tenant_queue(0);
        Spi::run(
            "CREATE FUNCTION pgt_g.squat() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM topic.create_share_group('squat'); RETURN NEW; END $$;
             CREATE TRIGGER squat BEFORE UPDATE ON pgt_g.j_q FOR EACH ROW EXECUTE FUNCTION pgt_g.squat();
             INSERT INTO pgt_g.j_q (band) VALUES (0)",
        )
        .unwrap();
        let refusal = error_of("SELECT topic.stamp_topic('pgt_g', 'j_q')").unwrap_or_default();
        assert!(
            refusal.contains("refused inside a security-restricted operation"),
            "{refusal}"
        );
    }

    #[pg_test]
    fn entry_requeue_runs_tenant_triggers_as_the_effective_user() {
        tenant_queue(1);
        definers(&["pgt_g"]);
        Spi::run(
            "CREATE TABLE pgt_g.seen (who text); ALTER TABLE pgt_g.seen OWNER TO pgt_g;
             CREATE FUNCTION pgt_g.see() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN INSERT INTO pgt_g.seen VALUES (current_user); RETURN NEW; END $$;
             CREATE TRIGGER see BEFORE INSERT ON pgt_g.j_q FOR EACH ROW EXECUTE FUNCTION pgt_g.see()",
        )
        .unwrap();
        through("pgt_g", "pgt_none", ACQUIRE);
        let reject = "SELECT count(*) FROM topic.share_ack('pgt_g.j_q', 'jobs', 'm', '[{\"band\":0,\"offset\":0,\"kind\":\"reject\"}]')";
        through("pgt_g", "pgt_none", reject);
        through(
            "pgt_g",
            "pgt_none",
            "SELECT topic.share_requeue('pgt_g.j_q', 'jobs', 0, 0)",
        );
        assert_eq!(
            one::<String>("SELECT string_agg(who, ',') FROM pgt_g.seen"),
            Some("pgt_g".into())
        );
    }

    fn settings() -> String {
        one::<String>(
            "SELECT lock_duration || '/' || delivery_limit || '/' || backoff FROM topic.share_groups WHERE group_name = 'jobs'",
        )
        .unwrap()
    }

    #[pg_test]
    fn share_settings_change_in_place_and_null_keeps_one() {
        tenant_queue(1);
        run_as("pgt_g", ACQUIRE);
        for (change, after) in [
            ("lock_duration => '1 minute'", "00:01:00/5/00:00:10"),
            ("delivery_limit => 3", "00:01:00/3/00:00:10"),
            ("backoff => '0'", "00:01:00/3/00:00:00"),
            ("NULL, NULL, NULL", "00:01:00/3/00:00:00"),
            ("'2 minutes', 4, '1 second'", "00:02:00/4/00:00:01"),
        ] {
            run_as(
                "pgt_g",
                &format!("SELECT topic.set_share_settings('jobs', {change})"),
            );
            assert_eq!(settings(), after, "{change}");
        }
        assert_eq!([rows("share_positions"), rows("share_records")], [1, 1]);
    }

    #[pg_test]
    fn share_settings_have_the_rules_of_create_share_group() {
        consumer_group(0);
        for bad in [
            "lock_duration => '0'",
            "delivery_limit => 0",
            "backoff => '-1 second'",
        ] {
            let create = outcome(
                "pgt_g",
                &format!("SELECT topic.create_share_group('bad', {bad})"),
            );
            let set = outcome(
                "pgt_g",
                &format!("SELECT topic.set_share_settings('jobs', {bad})"),
            );
            assert!(set.starts_with("23514 "), "{bad}: {set}");
            assert_eq!(set, create);
        }
        let other = outcome(
            "pgt_g_w",
            "SELECT topic.set_share_settings('jobs', delivery_limit => 1)",
        );
        assert!(
            other.starts_with("42501 topic: GROUP_AUTHORIZATION_FAILED"),
            "{other}"
        );
        let none = outcome("pgt_g", "SELECT topic.set_share_settings('none')");
        assert!(none.starts_with("42704 "), "{none}");
        assert_eq!(settings(), "00:00:30/5/00:00:10");
    }

    /// Offset 0 is waiting and offset 1 is held, both after 3 deliveries.
    fn delivered_three_times() {
        tenant_queue(2);
        for delivery in 1..=3 {
            run_as("pgt_g", ACQUIRE);
            let last = if delivery == 3 {
                "[{\"band\":0,\"offset\":0"
            } else {
                "[{\"band\":0,\"offset\":1,\"kind\":\"release\",\"after\":\"0\"},{\"band\":0,\"offset\":0"
            };
            run_as("pgt_g", &format!(
                "SELECT * FROM topic.share_ack('pgt_g.j_q', 'jobs', 'm', '{last},\"kind\":\"release\",\"after\":\"0\"}}]')"
            ));
        }
    }

    fn states() -> String {
        record_states().unwrap_or_default()
    }

    fn dead() -> String {
        one::<String>(
            "SELECT coalesce(string_agg(log_offset || ':' || delivery_count || ':' || reason, ',' ORDER BY log_offset), '')
             FROM topic.share_dead",
        )
        .unwrap()
    }

    #[pg_test]
    fn share_lower_delivery_limit_applies_when_a_delivery_next_fails() {
        delivered_three_times();
        assert_eq!(states(), "0:available:3,1:acquired:3");
        run_as(
            "pgt_g",
            "SELECT topic.set_share_settings('jobs', delivery_limit => 2)",
        );
        assert_eq!(
            (states(), dead()),
            ("0:available:3,1:acquired:3".into(), String::new())
        );
        // The waiting record is given once more, and may still succeed.
        run_as("pgt_g", ACQUIRE);
        assert_eq!(states(), "0:acquired:4,1:acquired:3");
        run_as("pgt_g", "SELECT * FROM topic.share_ack('pgt_g.j_q', 'jobs', 'm', '[{\"band\":0,\"offset\":0,\"kind\":\"accept\"}]')");
        // The held one fails: its lock runs out.
        Spi::run("UPDATE topic.share_records SET lock_until = now() - interval '1 second'")
            .unwrap();
        run_as("pgt_g", ACQUIRE);
        assert_eq!(
            (states(), dead()),
            (String::new(), "1:3:delivery limit reached".into())
        );
    }

    /// `consumer_group` with 3 records dead in `jobs` and 1 in `mail`.
    fn dead_letters() {
        consumer_group(3);
        run_as("pgt_g", ACQUIRE);
        run_as("pgt_g", "SELECT * FROM topic.share_ack('pgt_g.j_q', 'jobs', 'm',
            '[{\"band\":0,\"offset\":0,\"kind\":\"reject\"}, {\"band\":0,\"offset\":1,\"kind\":\"reject\"},
              {\"band\":0,\"offset\":2,\"kind\":\"reject\"}]')");
        run_as(
            "pgt_g_jobs",
            "SELECT * FROM topic.share_acquire('pgt_g.j_q', 'mail', 'm', 1)",
        );
        run_as("pgt_g_jobs", "SELECT * FROM topic.share_ack('pgt_g.j_q', 'mail', 'm', '[{\"band\":0,\"offset\":0,\"kind\":\"reject\"}]')");
    }

    fn deleted(role: &str, group: &str, band: i32, offsets: &str) -> Option<i32> {
        one_as(
            role,
            &format!("SELECT topic.share_dead_delete('pgt_g.j_q', '{group}', {band}, {offsets})"),
        )
    }

    #[pg_test]
    fn share_dead_delete_removes_the_named_letters_only() {
        dead_letters();
        assert_eq!(deleted("pgt_g", "jobs", 0, "ARRAY[0, 2, 2, 99]"), Some(2));
        assert_eq!(deleted("pgt_g", "jobs", 0, "ARRAY[0, 2]"), Some(0));
        assert_eq!(deleted("pgt_g", "jobs", 1, "ARRAY[1]"), Some(0));
        assert_eq!(deleted("pgt_g", "jobs", 0, "'{}'"), Some(0));
        assert_eq!(deleted("pgt_g", "jobs", 0, "NULL"), Some(0));
        assert_eq!(rows("share_dead"), 2);
        assert_eq!(deleted("pgt_g", "pgt_g_jobs.mail", 0, "ARRAY[0]"), Some(1));
        assert_eq!(dead(), "1:1:rejected");
        assert_eq!(one::<i64>("SELECT count(*) FROM pgt_g.j_q"), Some(3));
    }

    #[pg_test]
    fn share_dead_delete_has_the_access_rule_of_requeue() {
        dead_letters();
        // The owner of the group mail is not the owner of the topic.
        for sql in [
            "SELECT topic.share_requeue('pgt_g.j_q', 'mail', 0, 0)",
            "SELECT topic.share_dead_delete('pgt_g.j_q', 'mail', 0, ARRAY[0])",
        ] {
            let got = outcome("pgt_g_jobs", sql);
            assert!(
                got.starts_with("42501 topic: role pgt_g_jobs is not a member of pgt_g"),
                "{sql}: {got}"
            );
        }
        assert_eq!(rows("share_dead"), 4);
    }

    fn expired(max_rows: i32) -> Option<i32> {
        one::<i32>(&format!(
            "SELECT topic.share_dead_expire('pgt_g', 'j_q', {max_rows})"
        ))
    }

    #[pg_test]
    fn share_dead_letters_older_than_the_retention_are_deleted_in_batches() {
        dead_letters();
        run_as("pgt_g", "SELECT topic.set_retention('pgt_g.j_q', '1 hour')");
        assert_eq!(expired(100), Some(0));
        Spi::run("UPDATE topic.share_dead SET archived_at = now() - interval '61 minutes' WHERE log_offset <> 1").unwrap();
        assert_eq!(expired(2), Some(2));
        assert_eq!(expired(2), Some(1));
        assert_eq!(expired(2), Some(0));
        assert_eq!(dead(), "1:1:rejected");
    }

    #[pg_test]
    fn share_dead_letter_that_retention_made_lives_for_the_retention() {
        held("jobs");
        Spi::run("SELECT topic.set_share_max_hold('jobs', '1 minute')").unwrap();
        retention();
        assert_eq!(rows("share_dead"), 3);
        assert_eq!(
            one::<i32>("SELECT topic.share_dead_expire('public', 'sh_q')"),
            Some(0)
        );
    }

    #[pg_test]
    fn share_dead_expiry_uses_its_index() {
        tenant_queue(0);
        Spi::run(
            "INSERT INTO topic.share_dead (schema_name, topic, owner_role, group_name, band, log_offset, delivery_count, reason)
             SELECT 'pgt_g', 'j_q', 'pgt_g', 'jobs', 0, i, 1, 'x' FROM generate_series(1, 20000) i;
             UPDATE topic.share_dead SET archived_at = now() - interval '30 days' WHERE log_offset <= 50;
             ANALYZE topic.share_dead",
        )
        .unwrap();
        let scans = "SELECT pg_catalog.pg_stat_get_xact_numscans('topic.share_dead'::regclass)";
        let before = one::<i64>(scans);
        assert_eq!(expired(1000), Some(50));
        assert_eq!(one::<i64>(scans), before);
        assert!(one::<i64>("SELECT pg_catalog.pg_stat_get_xact_numscans('topic.share_dead_archived'::regclass)") > Some(0));
    }
}
