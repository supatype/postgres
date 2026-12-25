//! The parts of share groups and delayed publish that read or write a tenant table from a worker
//! or a definer function. Each does so as the table owner, inside a security-restricted operation.
//! The rest of share groups is SQL, in sql/pg_topics.sql.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use pgrx::datum::JsonB;
use pgrx::prelude::*;
use pgrx::spi::{self, quote_qualified_identifier};

use crate::{arg, as_owner, guarded, in_transaction, text_arg, topic_owner};

fn owner_of(function: &str, schema_name: &str, topic: &str) -> spi::Result<pg_sys::Oid> {
    match topic_owner(schema_name, topic)? {
        Some(owner) => Ok(owner),
        None => error!("{function}: topic {schema_name}.{topic} does not exist"),
    }
}

/// The highest offset of each band in one partition of a topic.
#[pg_extern]
#[search_path(pg_catalog, pg_temp)]
fn partition_highest(
    schema_name: &str,
    topic: &str,
    partition: pg_sys::Oid,
) -> spi::Result<TableIterator<'static, (name!(band, i16), name!(highest, i64))>> {
    let owner = owner_of("topic.partition_highest", schema_name, topic)?;
    let table = Spi::get_one_with_args::<String>(
        "SELECT $1::pg_catalog.regclass::text",
        &[arg(partition, PgBuiltInOids::OIDOID.oid())],
    )?
    .unwrap_or_default();
    let rows = as_owner(owner, || {
        Spi::connect(|client| {
            client
                .select(
                    &format!(
                        "SELECT band, max(log_offset) FROM {table}
                         WHERE log_offset IS NOT NULL GROUP BY band"
                    ),
                    None,
                    &[],
                )?
                .map(|row| {
                    Ok((
                        row.get::<i16>(1)?.unwrap_or_default(),
                        row.get::<i64>(2)?.unwrap_or_default(),
                    ))
                })
                .collect::<spi::Result<Vec<_>>>()
        })
    })?;
    Ok(TableIterator::new(rows))
}

struct Dead {
    log_offset: i64,
    delivery_count: i32,
    key: Option<String>,
    value: Option<JsonB>,
    headers: Option<JsonB>,
    published_at: Option<TimestampWithTimeZone>,
}

/// The records at `offsets` of one band, read as the topic owner. One that retention or a delete
/// took keeps its offset and has no payload.
fn read_dead(
    owner: pg_sys::Oid,
    queue: &str,
    band: i16,
    offsets: Vec<i64>,
    delivery_counts: Vec<i32>,
) -> spi::Result<Vec<Dead>> {
    as_owner(owner, || {
        Spi::connect(|client| {
            client
                .select(
                    &format!(
                        "SELECT u.log_offset, u.delivery_count, q.key, q.value, q.headers, q.published_at
                         FROM unnest($2, $3) u(log_offset, delivery_count)
                         LEFT JOIN LATERAL (SELECT key::text AS key, value, headers, published_at FROM {queue}
                                            WHERE band = $1 AND log_offset = u.log_offset LIMIT 1) q ON true"
                    ),
                    None,
                    &[
                        arg(band, PgBuiltInOids::INT2OID.oid()),
                        arg(offsets, PgBuiltInOids::INT8ARRAYOID.oid()),
                        arg(delivery_counts, PgBuiltInOids::INT4ARRAYOID.oid()),
                    ],
                )?
                .map(|row| {
                    Ok(Dead {
                        log_offset: row.get(1)?.unwrap_or_default(),
                        delivery_count: row.get(2)?.unwrap_or_default(),
                        key: row.get(3)?,
                        value: row.get(4)?,
                        headers: row.get(5)?,
                        published_at: row.get(6)?,
                    })
                })
                .collect()
        })
    })
}

/// Copies records into topic.share_dead, so they outlive retention. A group that bound to the topic
/// again can bury an offset twice, and then the newer letter replaces the older one.
#[pg_extern]
#[search_path(pg_catalog, pg_temp)]
fn share_bury(
    schema_name: &str,
    topic: &str,
    group_name: &str,
    band: i16,
    offsets: Vec<i64>,
    delivery_counts: Vec<i32>,
    reason: &str,
) -> spi::Result<()> {
    let owner = owner_of("topic.share_bury", schema_name, topic)?;
    let queue = quote_qualified_identifier(schema_name, topic);
    for dead in read_dead(owner, &queue, band, offsets, delivery_counts)? {
        Spi::run_with_args(
            "INSERT INTO topic.share_dead (schema_name, topic, group_name, band, log_offset, key, value,
                                           headers, published_at, delivery_count, reason)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
             ON CONFLICT (schema_name, topic, group_name, band, log_offset) DO UPDATE
             SET key = EXCLUDED.key, value = EXCLUDED.value, headers = EXCLUDED.headers,
                 published_at = EXCLUDED.published_at, delivery_count = EXCLUDED.delivery_count,
                 reason = EXCLUDED.reason, archived_at = now()",
            &[
                text_arg(schema_name),
                text_arg(topic),
                text_arg(group_name),
                arg(band, PgBuiltInOids::INT2OID.oid()),
                arg(dead.log_offset, PgBuiltInOids::INT8OID.oid()),
                arg(dead.key, PgBuiltInOids::TEXTOID.oid()),
                arg(dead.value, PgBuiltInOids::JSONBOID.oid()),
                arg(dead.headers, PgBuiltInOids::JSONBOID.oid()),
                arg(dead.published_at, PgBuiltInOids::TIMESTAMPTZOID.oid()),
                arg(dead.delivery_count, PgBuiltInOids::INT4OID.oid()),
                text_arg(reason),
            ],
        )?;
    }
    Ok(())
}

struct Due {
    band: i16,
    key: Option<String>,
    value: Option<JsonB>,
    headers: Option<JsonB>,
    publisher: String,
}

fn take_due(schema_name: &str, topic: &str, max_rows: i32) -> spi::Result<Vec<Due>> {
    Spi::connect_mut(|client| {
        client
            .update(
                "WITH due AS MATERIALIZED (
                     SELECT id FROM topic.scheduled
                     WHERE schema_name = $1 AND topic = $2 AND not_before <= now()
                     ORDER BY not_before, id LIMIT $3 FOR UPDATE SKIP LOCKED),
                 moved AS (
                     DELETE FROM topic.scheduled s USING due WHERE s.id = due.id RETURNING s.*)
                 SELECT band, key::text, value, headers, published_by::text FROM moved
                 ORDER BY not_before, id",
                None,
                &[
                    text_arg(schema_name),
                    text_arg(topic),
                    arg(max_rows, PgBuiltInOids::INT4OID.oid()),
                ],
            )?
            .map(|row| {
                Ok(Due {
                    band: row.get(1)?.unwrap_or_default(),
                    key: row.get(2)?,
                    value: row.get(3)?,
                    headers: row.get(4)?,
                    publisher: row.get(5)?.unwrap_or_default(),
                })
            })
            .collect()
    })
}

/// Moves the delayed publishes that are due into the topic, in `not_before` order.
///
/// The table owner inserts, and then sets `published_by` back to the publisher: the queue's insert
/// trigger refuses a row that names another role, and inserting as the publisher would run tenant
/// triggers with the publisher's rights.
#[pg_extern]
#[search_path(pg_catalog, pg_temp)]
fn move_scheduled(
    schema_name: &str,
    topic: &str,
    max_rows: default!(i32, 1000),
) -> spi::Result<i32> {
    let owner = owner_of("topic.move_scheduled", schema_name, topic)?;
    let queue = quote_qualified_identifier(schema_name, topic);
    let due = take_due(schema_name, topic, max_rows)?;
    let moved = due.len() as i32;
    as_owner(owner, || -> spi::Result<()> {
        for row in due {
            let (published_at, seq) = Spi::get_two_with_args::<TimestampWithTimeZone, i64>(
                &format!(
                    "INSERT INTO {queue} (band, key, value, headers) VALUES ($1, $2, $3, $4)
                     RETURNING published_at, seq"
                ),
                &[
                    arg(row.band, PgBuiltInOids::INT2OID.oid()),
                    arg(row.key, PgBuiltInOids::TEXTOID.oid()),
                    arg(row.value, PgBuiltInOids::JSONBOID.oid()),
                    arg(row.headers, PgBuiltInOids::JSONBOID.oid()),
                ],
            )?;
            Spi::run_with_args(
                &format!(
                    "UPDATE {queue} SET published_by = $1 WHERE published_at = $2 AND seq = $3"
                ),
                &[
                    text_arg(&row.publisher),
                    arg(published_at, PgBuiltInOids::TIMESTAMPTZOID.oid()),
                    arg(seq, PgBuiltInOids::INT8OID.oid()),
                ],
            )?;
        }
        Ok(())
    })?;
    Ok(moved)
}

/// The topics that have a delayed publish due, among the ones `filter` selects.
pub(crate) fn due_topics(filter: &str) -> spi::Result<Vec<(String, String)>> {
    Spi::connect(|client| {
        client
            .select(
                &format!(
                    "SELECT schema_name, topic FROM topic.topic_config c
                     WHERE {filter} AND EXISTS (SELECT FROM topic.scheduled s
                         WHERE s.schema_name = c.schema_name AND s.topic = c.topic AND s.not_before <= now())"
                ),
                None,
                &[],
            )?
            .map(|row| {
                Ok((
                    row.get(1)?.unwrap_or_default(),
                    row.get(2)?.unwrap_or_default(),
                ))
            })
            .collect()
    })
}

pub(crate) fn move_due(schema_name: &str, topic: &str) -> i32 {
    in_transaction(|| move_scheduled(schema_name, topic, 1000))
}

/// What a stamper does before it stamps: each topic with a due delayed publish moves its rows in a
/// transaction of its own, so a failing one never aborts stamping. Returns the topics that got rows.
pub(crate) fn move_all_due(
    worker: &str,
    filter: &str,
    retry_after: &mut HashMap<(String, String), Instant>,
) -> Vec<(String, String)> {
    let due = guarded(worker, || in_transaction(|| due_topics(filter))).unwrap_or_default();
    let mut moved = Vec::new();
    for key in due {
        if retry_after.get(&key).is_some_and(|at| Instant::now() < *at) {
            continue;
        }
        match guarded(worker, || move_due(&key.0, &key.1)) {
            Some(_) => {
                retry_after.remove(&key);
                moved.push(key);
            }
            None => {
                retry_after.insert(key, Instant::now() + Duration::from_secs(1));
            }
        }
    }
    moved
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use crate::tests::{error_of, one, tenant};
    use pgrx::prelude::*;

    /// A topic with `records` stamped records and the share group `jobs`.
    fn queue(topic: &str, bands: i32, records: i32) {
        Spi::run(&format!(
            "SELECT topic.create_topic('public.{topic}', {bands});
             SELECT topic.create_share_group('jobs');
             SELECT topic.publish('public.{topic}', jsonb_build_object('i', i)) FROM generate_series(1, {records}) i;
             SELECT topic.stamp_topic('public', '{topic}');"
        ))
        .unwrap();
    }

    /// The records a member gets, as `band:offset:delivery_count`.
    fn acquire(topic: &str, member: &str, max: i32) -> Vec<String> {
        one::<Vec<String>>(&format!(
            "SELECT coalesce(array_agg(band || ':' || log_offset || ':' || delivery_count ORDER BY band, log_offset), '{{}}')
             FROM topic.share_acquire('public.{topic}', 'jobs', '{member}', {max})"
        ))
        .unwrap()
    }

    /// The acks that could not be applied, as `band:offset:kind`.
    fn ack(topic: &str, member: &str, acks: &str) -> Vec<String> {
        one::<Vec<String>>(&format!(
            "SELECT coalesce(array_agg(band || ':' || log_offset || ':' || kind), '{{}}')
             FROM topic.share_ack('public.{topic}', 'jobs', '{member}', '{acks}'::jsonb)"
        ))
        .unwrap()
    }

    fn expire_locks() {
        Spi::run("UPDATE topic.share_records SET lock_until = now() - interval '1 second' WHERE state = 'acquired'")
            .unwrap();
    }

    fn rows(table: &str) -> i64 {
        one::<i64>(&format!("SELECT count(*) FROM topic.{table}")).unwrap()
    }

    fn dead() -> Option<String> {
        one::<String>(
            "SELECT coalesce(string_agg(band || ':' || log_offset || ':' || delivery_count || ':' || reason
                                        || ':' || (value ->> 'i'), ',' ORDER BY band, log_offset), '')
             FROM topic.share_dead",
        )
    }

    #[pg_test]
    fn share_acquire_gives_each_record_to_one_member() {
        queue("sh_q", 1, 5);
        assert_eq!(acquire("sh_q", "a", 3), ["0:0:1", "0:1:1", "0:2:1"]);
        assert_eq!(acquire("sh_q", "b", 10), ["0:3:1", "0:4:1"]);
        assert_eq!(acquire("sh_q", "c", 10), Vec::<String>::new());
        assert_eq!(
            one::<String>(
                "SELECT value ->> 'i' FROM topic.share_acquire('public.sh_q', 'jobs', 'a', 0)
                 UNION ALL SELECT 'none'"
            ),
            Some("none".into())
        );
    }

    #[pg_test]
    fn share_acquire_returns_the_payload_across_bands() {
        queue("sh_q", 4, 8);
        assert_eq!(
            one::<Vec<i32>>(
                "SELECT array_agg((value ->> 'i')::int ORDER BY (value ->> 'i')::int)
                 FROM topic.share_acquire('public.sh_q', 'jobs', 'a', 100)"
            ),
            Some((1..=8).collect())
        );
    }

    #[pg_test]
    fn share_lock_expiry_returns_an_unacked_record() {
        queue("sh_q", 1, 1);
        assert_eq!(acquire("sh_q", "a", 1), ["0:0:1"]);
        assert_eq!(acquire("sh_q", "b", 1), Vec::<String>::new());
        expire_locks();
        assert_eq!(
            ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"accept"}]"#),
            ["0:0:accept"]
        );
        assert_eq!(acquire("sh_q", "b", 1), ["0:0:2"]);
        assert_eq!(
            ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"accept"}]"#),
            ["0:0:accept"]
        );
        assert_eq!(
            ack("sh_q", "b", r#"[{"band":0,"offset":0,"kind":"accept"}]"#),
            Vec::<String>::new()
        );
    }

    #[pg_test]
    fn share_release_after_is_not_delivered_early() {
        queue("sh_q", 1, 1);
        acquire("sh_q", "a", 1);
        assert_eq!(
            ack(
                "sh_q",
                "a",
                r#"[{"band":0,"offset":0,"kind":"release","after":"1 hour"}]"#
            ),
            Vec::<String>::new()
        );
        assert_eq!(acquire("sh_q", "a", 1), Vec::<String>::new());
        Spi::run("UPDATE topic.share_records SET available_at = now()").unwrap();
        assert_eq!(acquire("sh_q", "a", 1), ["0:0:2"]);
        ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"release"}]"#);
        assert_eq!(
            one::<bool>(
                "SELECT available_at - now() BETWEEN interval '19 seconds' AND interval '25 seconds'
                 FROM topic.share_records"
            ),
            Some(true)
        );
    }

    #[pg_test]
    fn share_fifth_failure_is_dead_lettered_with_its_reason() {
        queue("sh_q", 1, 2);
        for delivery in 1..=5 {
            assert_eq!(acquire("sh_q", "a", 1), [format!("0:0:{delivery}")]);
            ack(
                "sh_q",
                "a",
                r#"[{"band":0,"offset":0,"kind":"release","after":"0 seconds"}]"#,
            );
        }
        assert_eq!(dead(), Some("0:0:5:delivery limit reached:1".into()));
        for delivery in 1..=5 {
            assert_eq!(acquire("sh_q", "a", 1), [format!("0:1:{delivery}")]);
            expire_locks();
        }
        assert_eq!(acquire("sh_q", "a", 1), Vec::<String>::new());
        assert_eq!(
            dead(),
            Some("0:0:5:delivery limit reached:1,0:1:5:delivery limit reached:2".into())
        );
    }

    #[pg_test]
    fn share_reject_dead_letters_at_once() {
        queue("sh_q", 1, 1);
        acquire("sh_q", "a", 1);
        ack(
            "sh_q",
            "a",
            r#"[{"band":0,"offset":0,"kind":"reject","reason":"bad payload"}]"#,
        );
        assert_eq!(dead(), Some("0:0:1:bad payload:1".into()));
        assert_eq!(acquire("sh_q", "a", 1), Vec::<String>::new());
        assert_eq!(rows("share_records"), 0);
    }

    #[pg_test]
    fn share_renew_extends_the_lock() {
        queue("sh_q", 1, 1);
        acquire("sh_q", "a", 1);
        Spi::run(
            "UPDATE topic.share_records SET lock_until = clock_timestamp() + interval '5 seconds'",
        )
        .unwrap();
        ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"renew"}]"#);
        assert_eq!(
            one::<bool>(
                "SELECT lock_until > clock_timestamp() + interval '20 seconds' FROM topic.share_records"
            ),
            Some(true)
        );
    }

    #[pg_test]
    fn share_state_shrinks_as_the_window_advances() {
        queue("sh_q", 1, 10);
        acquire("sh_q", "a", 6);
        assert_eq!(rows("share_records"), 6);
        ack(
            "sh_q",
            "a",
            r#"[{"band":0,"offset":1,"kind":"accept"},{"band":0,"offset":2,"kind":"accept"}]"#,
        );
        assert_eq!(rows("share_records"), 4);
        ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"accept"}]"#);
        assert_eq!(rows("share_records"), 3);
        let window = "SELECT ARRAY[start_offset, end_offset] FROM topic.share_positions";
        assert_eq!(one::<Vec<i64>>(window), Some(vec![0, 6]));
        assert_eq!(acquire("sh_q", "a", 1), ["0:6:1"]);
        assert_eq!(one::<Vec<i64>>(window), Some(vec![3, 7]));
        ack(
            "sh_q",
            "a",
            r#"[{"band":0,"offset":3,"kind":"accept"},{"band":0,"offset":4,"kind":"accept"},{"band":0,"offset":5,"kind":"accept"},{"band":0,"offset":6,"kind":"accept"}]"#,
        );
        assert_eq!(rows("share_records"), 0);
    }

    #[pg_test]
    fn share_window_holds_at_most_max_in_flight() {
        queue("sh_q", 1, 10);
        Spi::run("UPDATE topic.share_groups SET max_in_flight = 3").unwrap();
        assert_eq!(acquire("sh_q", "a", 10).len(), 3);
        assert_eq!(acquire("sh_q", "b", 10), Vec::<String>::new());
        ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"accept"}]"#);
        assert_eq!(acquire("sh_q", "b", 10), ["0:3:1"]);
    }

    #[pg_test]
    fn share_release_member_and_requeue() {
        queue("sh_q", 1, 3);
        acquire("sh_q", "a", 2);
        assert_eq!(
            one::<i32>("SELECT topic.share_release_member('jobs', 'a')"),
            Some(2)
        );
        assert_eq!(acquire("sh_q", "b", 2), ["0:0:2", "0:1:2"]);
        ack("sh_q", "b", r#"[{"band":0,"offset":0,"kind":"reject"}]"#);
        assert_eq!(dead(), Some("0:0:2:rejected:1".into()));
        Spi::run("SELECT topic.share_requeue('public.sh_q', 'jobs', 0, 0)").unwrap();
        assert_eq!(rows("share_dead"), 0);
        Spi::run("SELECT topic.stamp_topic('public', 'sh_q')").unwrap();
        assert_eq!(
            one::<String>("SELECT value ->> 'i' FROM public.sh_q WHERE log_offset = 3"),
            Some("1".into())
        );
    }

    #[pg_test]
    fn share_lag_counts_every_state() {
        queue("sh_q", 1, 5);
        assert_eq!(lag(), Some("5/0/0/0/true".into()));
        acquire("sh_q", "a", 2);
        ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"reject"}]"#);
        Spi::run(
            "SELECT topic.publish('public.sh_q', '{}', not_before => now() + interval '1 hour')",
        )
        .unwrap();
        assert_eq!(lag(), Some("3/1/1/1/true".into()));
        assert_eq!(
            one::<i64>(
                "SELECT sum(available)::bigint FROM topic.share_backlog WHERE group_name = 'jobs'"
            ),
            Some(3)
        );
        assert_eq!(
            one::<String>("SELECT share_dead || ':' || coalesce(retention_held, '-') FROM topic.health() WHERE topic = 'sh_q'"),
            Some("1:-".into())
        );
    }

    fn lag() -> Option<String> {
        one::<String>(
            "SELECT available || '/' || acquired || '/' || delayed || '/' || dead || '/'
                    || (oldest_available_age >= interval '0')
             FROM topic.share_lag('public.sh_q', 'jobs')",
        )
    }

    #[pg_test]
    fn share_delayed_publish_waits_for_not_before() {
        Spi::run(
            "SELECT topic.create_topic('public.sh_q', 1);
             SELECT topic.create_share_group('jobs');
             SELECT topic.publish('public.sh_q', '{\"i\": 1}', not_before => now() + interval '1 hour');
             SELECT topic.publish('public.sh_q', '{\"i\": 2}', not_before => now() - interval '1 hour')",
        )
        .unwrap();
        assert_eq!(rows("scheduled"), 1);
        assert_eq!(
            one::<i32>("SELECT topic.move_scheduled('public', 'sh_q')"),
            Some(0)
        );
        Spi::run("SELECT topic.stamp_topic('public', 'sh_q')").unwrap();
        assert_eq!(acquire("sh_q", "a", 10), ["0:0:1"]);
        Spi::run("UPDATE topic.scheduled SET not_before = now() - interval '1 second'").unwrap();
        assert_eq!(
            one::<i32>("SELECT topic.move_scheduled('public', 'sh_q')"),
            Some(1)
        );
        Spi::run("SELECT topic.stamp_topic('public', 'sh_q')").unwrap();
        assert_eq!(acquire("sh_q", "a", 10), ["0:1:1"]);
        assert_eq!(rows("scheduled"), 0);
    }

    #[pg_test]
    fn share_delayed_publish_keeps_the_publisher() {
        tenant("pgt_sched");
        Spi::run(
            "CREATE ROLE pgt_sched_pub;
             GRANT USAGE ON SCHEMA pgt_sched TO pgt_sched_pub;
             SET LOCAL ROLE pgt_sched;
             SELECT topic.create_topic('pgt_sched.s_q', 1);
             SELECT topic.grant_publish('pgt_sched.s_q', 'pgt_sched_pub');
             RESET ROLE;
             SET LOCAL ROLE pgt_sched_pub;
             SELECT topic.publish('pgt_sched.s_q', NULL, 'k', not_before => now() + interval '1 hour');
             RESET ROLE;
             UPDATE topic.scheduled SET not_before = now()",
        )
        .unwrap();
        assert_eq!(
            one::<i32>("SELECT topic.move_scheduled('pgt_sched', 's_q')"),
            Some(1)
        );
        assert_eq!(
            one::<String>(
                "SELECT published_by || ':' || key || ':' || (value IS NULL) FROM pgt_sched.s_q"
            ),
            Some("pgt_sched_pub:k:true".into())
        );
    }

    #[pg_test]
    fn share_delayed_publish_needs_publish_rights() {
        tenant("pgt_sched");
        Spi::run(
            "CREATE ROLE pgt_sched_none;
             GRANT USAGE ON SCHEMA pgt_sched TO pgt_sched_none;
             SET LOCAL ROLE pgt_sched;
             SELECT topic.create_topic('pgt_sched.s_q', 1);
             RESET ROLE",
        )
        .unwrap();
        Spi::run("SET LOCAL ROLE pgt_sched_none").unwrap();
        let publish = error_of(
            "SELECT topic.publish('pgt_sched.s_q', '{}', not_before => now() + interval '1 hour')",
        );
        let forged = error_of(
            "INSERT INTO topic.scheduled (schema_name, topic, band, not_before, published_by)
             VALUES ('pgt_sched', 's_q', 0, now(), 'pgt_sched')",
        );
        Spi::run("RESET ROLE").unwrap();
        assert!(publish.is_some_and(|e| e.contains("row-level security")));
        assert!(forged.is_some_and(|e| e.contains("permission denied")));
        assert_eq!(rows("scheduled"), 0);
    }

    #[pg_test]
    fn share_refuses_a_role_without_consume() {
        tenant("pgt_sh");
        Spi::run(
            "CREATE ROLE pgt_sh_worker; CREATE ROLE pgt_sh_other;
             GRANT USAGE ON SCHEMA pgt_sh TO pgt_sh_worker, pgt_sh_other;
             SET LOCAL ROLE pgt_sh;
             SELECT topic.create_topic('pgt_sh.j_q', 1);
             SELECT topic.create_share_group('jobs');
             SELECT topic.publish('pgt_sh.j_q', '{}');
             RESET ROLE;
             SELECT topic.stamp_topic('pgt_sh', 'j_q');
             RESET row_security",
        )
        .unwrap();
        let calls = [
            "SELECT * FROM topic.share_acquire('pgt_sh.j_q', 'jobs', 'm')",
            "SELECT * FROM topic.share_ack('pgt_sh.j_q', 'jobs', 'm', '[]')",
            "SELECT * FROM topic.share_lag('pgt_sh.j_q', 'jobs')",
            "SELECT topic.share_requeue('pgt_sh.j_q', 'jobs', 0, 0)",
        ];
        let state = |sql: &str| error_of(sql).unwrap_or_else(|| panic!("not refused: {sql}"));
        Spi::run("SET LOCAL ROLE pgt_sh_other").unwrap();
        for sql in calls {
            assert!(
                state(sql).contains("may not consume") || state(sql).contains("is not a member")
            );
        }
        Spi::run("RESET ROLE; GRANT pgt_sh TO pgt_sh_worker").unwrap();
        Spi::run("SET LOCAL ROLE pgt_sh_worker").unwrap();
        let got = one::<i64>("SELECT count(*) FROM topic.share_acquire('pgt_sh.j_q', 'jobs', 'w')");
        let peek = one::<i64>("SELECT count(*) FROM topic.share_records");
        let write = error_of("UPDATE topic.share_records SET state = 'archived'");
        Spi::run("RESET ROLE; SET LOCAL ROLE pgt_sh_other").unwrap();
        let held = error_of("SELECT topic.share_release_member('jobs', 'w')");
        let requeue = error_of(calls[3]);
        Spi::run("RESET ROLE").unwrap();
        assert_eq!(got, Some(1));
        assert!(requeue.is_some_and(|e| e.contains("is not a member")));
        assert_eq!(peek, Some(1));
        assert!(write.is_some_and(|e| e.contains("permission denied")));
        assert!(held.is_some_and(|e| e.contains("GROUP_AUTHORIZATION_FAILED")));
    }

    #[pg_test]
    fn share_group_of_a_reader_cannot_bind_another_owners_topic() {
        tenant("pgt_sh");
        Spi::run(
            "CREATE ROLE pgt_sh_reader;
             GRANT USAGE ON SCHEMA pgt_sh TO pgt_sh_reader;
             SET LOCAL ROLE pgt_sh;
             SELECT topic.create_topic('pgt_sh.j_q', 1);
             SELECT topic.grant_consume('pgt_sh.j_q', 'pgt_sh_reader');
             RESET ROLE;
             CREATE SCHEMA pgt_sh_own AUTHORIZATION pgt_sh_reader;
             SET LOCAL ROLE pgt_sh_reader;
             SELECT topic.create_topic('pgt_sh_own.o_q', 1);
             SELECT topic.create_share_group('mine')",
        )
        .unwrap();
        let bound = error_of("SELECT * FROM topic.share_acquire('pgt_sh.j_q', 'mine', 'm')");
        Spi::run("RESET ROLE").unwrap();
        assert!(bound.is_some_and(|e| e.contains("does not own")));
    }

    #[pg_test]
    fn drop_topic_removes_share_state() {
        queue("sh_q", 2, 6);
        acquire("sh_q", "a", 6);
        ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"reject"}]"#);
        Spi::run(
            "SELECT topic.publish('public.sh_q', '{}', not_before => now() + interval '1 hour')",
        )
        .unwrap();
        assert!(rows("share_positions") > 0 && rows("share_dead") == 1 && rows("scheduled") == 1);
        Spi::run("SELECT topic.drop_topic('public.sh_q')").unwrap();
        assert_eq!(
            [
                rows("share_positions"),
                rows("share_records"),
                rows("share_dead"),
                rows("scheduled"),
                rows("share_groups")
            ],
            [0, 0, 0, 0, 1]
        );
    }

    /// A tenant `pgt_g` with a one band topic, the group `jobs` and `records` stamped records.
    fn tenant_queue(records: i32) {
        tenant("pgt_g");
        Spi::run(&format!(
            "SET LOCAL ROLE pgt_g;
             SELECT topic.create_topic('pgt_g.j_q', 1);
             SELECT topic.create_share_group('jobs');
             SELECT topic.publish('pgt_g.j_q', '{{}}') FROM generate_series(1, {records});
             RESET ROLE;
             SELECT topic.stamp_topic('pgt_g', 'j_q')"
        ))
        .unwrap();
    }

    /// The error of `sql` run as `role`, or `None` when it succeeds.
    fn error_as(role: &str, sql: &str) -> Option<String> {
        Spi::run(&format!("SET LOCAL ROLE {role}")).unwrap();
        let error = error_of(sql);
        Spi::run("RESET ROLE").unwrap();
        error
    }

    fn refused(role: &str, sql: &str, why: &str) {
        let error = error_as(role, sql);
        assert!(
            error.as_deref().is_some_and(|e| e.contains(why)),
            "{role}: {sql}: {error:?}"
        );
    }

    #[pg_test]
    fn share_use_needs_membership_of_the_group_owner() {
        tenant_queue(2);
        Spi::run(
            "CREATE ROLE pgt_g_reader;
             GRANT USAGE ON SCHEMA pgt_g TO pgt_g_reader;
             SET LOCAL ROLE pgt_g;
             SELECT topic.grant_consume('pgt_g.j_q', 'pgt_g_reader');
             RESET ROLE",
        )
        .unwrap();
        for sql in [
            "SELECT * FROM topic.share_acquire('pgt_g.j_q', 'jobs', 'm')",
            "SELECT * FROM topic.share_ack('pgt_g.j_q', 'jobs', 'm', '[]')",
            "SELECT * FROM topic.share_lag('pgt_g.j_q', 'jobs')",
            "SELECT topic.share_release_member('jobs', 'm')",
        ] {
            refused("pgt_g_reader", sql, "GROUP_AUTHORIZATION_FAILED");
        }
        Spi::run("GRANT pgt_g TO pgt_g_reader").unwrap();
        let taken = "SELECT * FROM topic.share_acquire('pgt_g.j_q', 'jobs', 'm')";
        assert_eq!(error_as("pgt_g_reader", taken), None);
        assert_eq!(rows("share_records"), 2);
    }

    #[pg_test]
    fn share_group_needs_a_creator_who_owns_a_topic() {
        Spi::run("CREATE ROLE pgt_nobody").unwrap();
        refused(
            "pgt_nobody",
            "SELECT topic.create_share_group('squat')",
            "owns no topic",
        );
        let newline = error_of("SELECT topic.create_share_group(E'a\\nb')");
        assert!(newline.is_some_and(|e| e.contains("not a valid group name")));
    }

    #[pg_test]
    fn share_group_is_dropped_by_its_owner_only() {
        tenant_queue(3);
        tenant("pgt_other");
        Spi::run(
            "SET LOCAL ROLE pgt_g; SELECT * FROM topic.share_acquire('pgt_g.j_q', 'jobs', 'm', 2)",
        )
        .unwrap();
        ack_tenant(r#"[{"band":0,"offset":0,"kind":"reject"}]"#);
        Spi::run("RESET ROLE").unwrap();
        refused(
            "pgt_other",
            "SELECT topic.drop_share_group('jobs')",
            "GROUP_AUTHORIZATION_FAILED",
        );
        assert_eq!(
            error_as("pgt_g", "SELECT topic.drop_share_group('jobs')"),
            None
        );
        assert_eq!(
            [
                rows("share_groups"),
                rows("share_positions"),
                rows("share_records"),
                rows("share_dead")
            ],
            [0, 0, 0, 0]
        );
        refused(
            "pgt_g",
            "SELECT topic.drop_share_group('jobs')",
            "does not exist",
        );
    }

    fn ack_tenant(acks: &str) {
        Spi::run(&format!(
            "SELECT * FROM topic.share_ack('pgt_g.j_q', 'jobs', 'm', '{acks}'::jsonb)"
        ))
        .unwrap();
    }

    #[pg_test]
    fn share_group_unbinds_from_one_topic() {
        queue("sh_q", 1, 2);
        Spi::run(
            "SELECT topic.create_topic('public.two_q', 1);
             SELECT * FROM topic.share_acquire('public.two_q', 'jobs', 'a')",
        )
        .unwrap();
        acquire("sh_q", "a", 2);
        ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"reject"}]"#);
        Spi::run("SELECT topic.unbind_share_group('public.sh_q', 'jobs')").unwrap();
        assert_eq!(
            one::<String>("SELECT string_agg(topic, ',') FROM topic.share_positions"),
            Some("two_q".into())
        );
        assert_eq!(
            [
                rows("share_records"),
                rows("share_dead"),
                rows("share_groups")
            ],
            [0, 1, 1]
        );
        // The group binds again, and a second dead letter at the same offset replaces the first.
        assert_eq!(acquire("sh_q", "a", 1), ["0:0:1"]);
        ack(
            "sh_q",
            "a",
            r#"[{"band":0,"offset":0,"kind":"reject","reason":"again"}]"#,
        );
        assert_eq!(dead(), Some("0:0:1:again:1".into()));
    }

    #[pg_test]
    fn share_state_holds_only_unfinished_records() {
        queue("sh_q", 1, 10);
        Spi::run("UPDATE topic.share_groups SET max_in_flight = 3").unwrap();
        assert_eq!(acquire("sh_q", "a", 10).len(), 3);
        ack(
            "sh_q",
            "a",
            r#"[{"band":0,"offset":1,"kind":"accept"},{"band":0,"offset":2,"kind":"reject"}]"#,
        );
        assert_eq!(rows("share_records"), 1);
        assert_eq!(acquire("sh_q", "b", 10), ["0:3:1", "0:4:1"]);
        assert_eq!(rows("share_records"), 3);
    }

    #[pg_test]
    fn share_max_in_flight_is_set_by_the_owner_within_bounds() {
        tenant_queue(0);
        tenant("pgt_other");
        let set = |n: i64| format!("SELECT topic.set_share_max_in_flight('jobs', {n})");
        refused("pgt_other", &set(5), "GROUP_AUTHORIZATION_FAILED");
        refused("pgt_g", &set(0), "max_in_flight");
        refused("pgt_g", &set(10_001), "max_in_flight");
        assert_eq!(error_as("pgt_g", &set(10_000)), None);
        assert_eq!(
            one::<i32>("SELECT max_in_flight FROM topic.share_groups"),
            Some(10_000)
        );
    }

    #[pg_test]
    fn share_default_backoff_does_not_overflow() {
        Spi::run(
            "SELECT topic.create_topic('public.sh_q', 1);
             SELECT topic.create_share_group('jobs', backoff => '100000000 days');
             SELECT topic.publish('public.sh_q', '{}');
             SELECT topic.stamp_topic('public', 'sh_q')",
        )
        .unwrap();
        for _ in 0..2 {
            acquire("sh_q", "a", 1);
            ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"release"}]"#);
            Spi::run("UPDATE topic.share_records SET available_at = now()").unwrap();
        }
        assert_eq!(acquire("sh_q", "a", 1), ["0:0:3"]);
    }

    #[pg_test]
    fn share_record_with_no_payload_is_given_back_untouched() {
        queue("sh_q", 1, 3);
        acquire("sh_q", "a", 0);
        Spi::run("DELETE FROM public.sh_q WHERE log_offset = 1").unwrap();
        assert_eq!(acquire("sh_q", "a", 10), ["0:0:1", "0:2:1"]);
        assert_eq!(
            one::<String>(
                "SELECT state || ':' || delivery_count || ':' || (member_id IS NULL) || ':' || (available_at > now())
                 FROM topic.share_records WHERE log_offset = 1"
            ),
            Some("available:0:true:true".into())
        );
    }

    #[pg_test]
    fn share_dead_is_read_by_the_owner_of_the_topic() {
        tenant("pgt_top");
        Spi::run(
            "CREATE ROLE pgt_grp; GRANT pgt_top TO pgt_grp;
             GRANT USAGE ON SCHEMA pgt_top TO pgt_grp;
             SET LOCAL ROLE pgt_top;
             SELECT topic.create_topic('pgt_top.j_q', 1);
             SET LOCAL ROLE pgt_grp;
             SELECT topic.create_share_group('jobs');
             SELECT topic.publish('pgt_top.j_q', '{}');
             RESET ROLE;
             SELECT topic.stamp_topic('pgt_top', 'j_q');
             RESET row_security;
             SET LOCAL ROLE pgt_grp;
             SELECT * FROM topic.share_acquire('pgt_top.j_q', 'jobs', 'm');
             SELECT * FROM topic.share_ack('pgt_top.j_q', 'jobs', 'm', '[{\"band\":0,\"offset\":0,\"kind\":\"reject\"}]');
             RESET ROLE",
        )
        .unwrap();
        let seen = |role: &str| {
            Spi::run(&format!("SET LOCAL ROLE {role}")).unwrap();
            let n = rows("share_dead");
            Spi::run("RESET ROLE").unwrap();
            n
        };
        assert_eq!((seen("pgt_top"), seen("pgt_grp")), (1, 1));
        Spi::run("REVOKE pgt_top FROM pgt_grp").unwrap();
        assert_eq!((seen("pgt_top"), seen("pgt_grp")), (1, 0));
    }

    #[pg_test]
    fn share_release_member_passes_over_a_topic_it_may_not_use() {
        tenant("pgt_a");
        tenant("pgt_b");
        Spi::run(
            "CREATE ROLE pgt_w; GRANT pgt_a, pgt_b TO pgt_w;
             SET LOCAL ROLE pgt_a;
             SELECT topic.create_topic('pgt_a.j_q', 1);
             SET LOCAL ROLE pgt_b;
             SELECT topic.create_topic('pgt_b.j_q', 1);
             SET LOCAL ROLE pgt_w;
             SELECT topic.create_share_group('jobs');
             SELECT topic.publish('pgt_a.j_q', '{}'), topic.publish('pgt_b.j_q', '{}');
             RESET ROLE;
             SELECT topic.stamp_topic('pgt_a', 'j_q'), topic.stamp_topic('pgt_b', 'j_q');
             SET LOCAL ROLE pgt_w;
             SELECT * FROM topic.share_acquire('pgt_a.j_q', 'jobs', 'm');
             SELECT * FROM topic.share_acquire('pgt_b.j_q', 'jobs', 'm');
             RESET ROLE;
             REVOKE pgt_a FROM pgt_w",
        )
        .unwrap();
        Spi::run("SET LOCAL ROLE pgt_w").unwrap();
        let released = one::<i32>("SELECT topic.share_release_member('jobs', 'm')");
        Spi::run("RESET ROLE").unwrap();
        assert_eq!(released, Some(1));
        assert_eq!(
            one::<String>("SELECT string_agg(schema_name || ':' || state, ',' ORDER BY schema_name) FROM topic.share_records"),
            Some("pgt_a:acquired,pgt_b:available".into())
        );
    }

    /// The topic `sh_q` with a partition of 3 records that is 10 minutes past a 1 minute retention,
    /// and the group `name` with one record acquired, one given back and one not yet taken.
    fn held(name: &str) {
        Spi::run(
            "SELECT topic.create_topic('public.sh_q', 1, retention => '1 minute', partition_interval => '1 minute');
             DO $$
             DECLARE old timestamptz := date_bin('1 minute', now(), '2000-01-01') - interval '10 minutes';
             BEGIN
                 EXECUTE format('CREATE TABLE public.sh_q_old PARTITION OF public.sh_q FOR VALUES FROM (%L) TO (%L)',
                                old, old + interval '1 minute');
                 CREATE UNIQUE INDEX ON public.sh_q_old (band, log_offset) WHERE log_offset IS NOT NULL;
                 INSERT INTO public.sh_q (band, value, published_at)
                 SELECT 0, jsonb_build_object('i', i), old + interval '1 second' FROM generate_series(1, 3) i;
             END $$;
             SELECT topic.stamp_topic('public', 'sh_q')",
        )
        .unwrap();
        Spi::run(&format!(
            "SELECT topic.create_share_group($g${name}$g$, lock_duration => '1 hour');
             SELECT * FROM topic.share_acquire('public.sh_q', $g${name}$g$, 'a', 2);
             SELECT * FROM topic.share_ack('public.sh_q', $g${name}$g$, 'a', '[{{\"band\":0,\"offset\":1,\"kind\":\"release\"}}]')"
        ))
        .unwrap();
    }

    fn retention() -> Option<String> {
        Spi::run("UPDATE topic.topic_config SET retention_hold_until = NULL").unwrap();
        one::<String>("SELECT topic.retention_next('public', 'sh_q')")
    }

    fn held_text() -> String {
        one::<String>(
            "SELECT coalesce(retention_held, '') FROM topic.health() WHERE topic = 'sh_q'",
        )
        .unwrap_or_default()
    }

    #[pg_test]
    fn share_retention_wins_after_max_hold() {
        held("jobs");
        assert_eq!(retention(), None);
        let warned = held_text();
        assert!(
            warned.starts_with("share group jobs holds 3 unfinished records past retention, which go to share_dead after "),
            "{warned}"
        );
        assert_eq!(rows("share_dead"), 0);
        Spi::run("SELECT topic.set_share_max_hold('jobs', '1 minute')").unwrap();
        assert!(retention().is_some_and(|c| c.contains("DETACH PARTITION")));
        assert_eq!(
            dead(),
            Some("0:0:1:retention:1,0:1:1:retention:2,0:2:0:retention:3".into())
        );
        assert_eq!(rows("share_records"), 0);
        assert_eq!(
            one::<Vec<i64>>("SELECT ARRAY[start_offset, end_offset] FROM topic.share_positions"),
            Some(vec![3, 3])
        );
        assert_eq!(
            one::<i64>("SELECT share_expired FROM topic.health() WHERE topic = 'sh_q'"),
            Some(3)
        );
    }

    #[pg_test]
    fn share_group_with_no_max_hold_keeps_its_partition() {
        held("Mail jobs");
        Spi::run("SELECT topic.set_share_max_hold('Mail jobs', NULL)").unwrap();
        assert_eq!(retention(), None);
        assert_eq!(
            held_text(),
            "share group \"Mail jobs\" holds 3 unfinished records past retention"
        );
        assert_eq!(rows("share_dead"), 0);
    }
}
