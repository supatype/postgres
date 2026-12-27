//! The parts of share groups and delayed publish that read or write a tenant table from a worker
//! or a definer function. Each does so as the table owner or the publisher, inside a
//! security-restricted operation.
//! The rest of share groups is SQL, in sql/pg_topics.sql.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use pgrx::datum::{DatumWithOid, JsonB};
use pgrx::prelude::*;
use pgrx::spi::{self, quote_qualified_identifier};

use crate::{arg, as_role, guarded, in_transaction, text_arg, topic_owner};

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
    let rows = as_role(owner, || {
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
    as_role(owner, || {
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

/// Copies records into topic.share_dead in one statement, so they outlive retention. A group that
/// bound to the topic again can bury an offset twice, and then the newer letter replaces the older
/// one.
#[pg_extern]
#[search_path(pg_catalog, pg_temp)]
#[allow(clippy::too_many_arguments)]
fn share_bury(
    schema_name: &str,
    topic: &str,
    owner_role: &str,
    group_name: &str,
    band: i16,
    offsets: Vec<i64>,
    delivery_counts: Vec<i32>,
    reason: &str,
) -> spi::Result<()> {
    let owner = owner_of("topic.share_bury", schema_name, topic)?;
    let queue = quote_qualified_identifier(schema_name, topic);
    let dead = read_dead(owner, &queue, band, offsets, delivery_counts)?;
    let letters = [
        text_arg(schema_name),
        text_arg(topic),
        text_arg(owner_role),
        text_arg(group_name),
        arg(band, PgBuiltInOids::INT2OID.oid()),
        text_arg(reason),
    ];
    insert_dead(letters, dead)
}

/// Inserts `dead` into topic.share_dead. `letters` holds what they all share: the topic, the group,
/// the band and the reason.
fn insert_dead(letters: [DatumWithOid<'_>; 6], dead: Vec<Dead>) -> spi::Result<()> {
    let columns = Columns::from(dead);
    let [schema_name, topic, owner_role, group_name, band, reason] = letters;
    Spi::run_with_args(
        "INSERT INTO topic.share_dead (schema_name, topic, owner_role, group_name, band, reason, log_offset,
                                       delivery_count, key, value, headers, published_at)
         SELECT $1, $2, $3, $4, $5, $6, u.*
         FROM unnest($7, $8, $9, $10, $11, $12) u
         ON CONFLICT (schema_name, topic, owner_role, group_name, band, log_offset) DO UPDATE
         SET key = EXCLUDED.key, value = EXCLUDED.value, headers = EXCLUDED.headers,
             published_at = EXCLUDED.published_at, delivery_count = EXCLUDED.delivery_count,
             reason = EXCLUDED.reason, archived_at = now()",
        &[
            schema_name,
            topic,
            owner_role,
            group_name,
            band,
            reason,
            arg(columns.log_offsets, PgBuiltInOids::INT8ARRAYOID.oid()),
            arg(columns.delivery_counts, PgBuiltInOids::INT4ARRAYOID.oid()),
            arg(columns.keys, PgBuiltInOids::TEXTARRAYOID.oid()),
            arg(columns.values, PgBuiltInOids::JSONBARRAYOID.oid()),
            arg(columns.headers, PgBuiltInOids::JSONBARRAYOID.oid()),
            arg(columns.published_at, PgBuiltInOids::TIMESTAMPTZARRAYOID.oid()),
        ],
    )
}

/// Dead records as one array for each column.
#[derive(Default)]
struct Columns {
    log_offsets: Vec<i64>,
    delivery_counts: Vec<i32>,
    keys: Vec<Option<String>>,
    values: Vec<Option<JsonB>>,
    headers: Vec<Option<JsonB>>,
    published_at: Vec<Option<TimestampWithTimeZone>>,
}

impl From<Vec<Dead>> for Columns {
    fn from(dead: Vec<Dead>) -> Self {
        let mut columns = Columns::default();
        for d in dead {
            columns.log_offsets.push(d.log_offset);
            columns.delivery_counts.push(d.delivery_count);
            columns.keys.push(d.key);
            columns.values.push(d.value);
            columns.headers.push(d.headers);
            columns.published_at.push(d.published_at);
        }
        columns
    }
}

/// The records among `bands` and `offsets`, taken in pairs, that the queue table no longer has. It
/// looks as the topic owner, so a row that row level security hides from a consumer is not missing.
#[pg_extern]
#[search_path(pg_catalog, pg_temp)]
fn share_missing(
    schema_name: &str,
    topic: &str,
    bands: Vec<i16>,
    offsets: Vec<i64>,
) -> spi::Result<TableIterator<'static, (name!(band, i16), name!(log_offset, i64))>> {
    let owner = owner_of("topic.share_missing", schema_name, topic)?;
    let queue = quote_qualified_identifier(schema_name, topic);
    let rows = as_role(owner, || {
        Spi::connect(|client| {
            client
                .select(
                    &format!(
                        "SELECT u.band, u.log_offset FROM unnest($1, $2) u(band, log_offset)
                         WHERE NOT EXISTS (SELECT FROM {queue} q
                                           WHERE q.band = u.band AND q.log_offset = u.log_offset)"
                    ),
                    None,
                    &[
                        arg(bands, PgBuiltInOids::INT2ARRAYOID.oid()),
                        arg(offsets, PgBuiltInOids::INT8ARRAYOID.oid()),
                    ],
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

/// Inserts delayed publishes of one publisher into the topic, in array order, as that role: its
/// privileges, the row level security checks and `current_user` in triggers are those of an immediate
/// publish. The operation is security restricted, so tenant code cannot leave the role.
#[pg_extern]
#[search_path(pg_catalog, pg_temp)]
fn scheduled_insert(
    schema_name: &str,
    topic: &str,
    publisher: &str,
    bands: Vec<i16>,
    keys: Vec<Option<String>>,
    payloads: Vec<Option<JsonB>>,
    headers: Vec<Option<JsonB>>,
) -> spi::Result<()> {
    let Some(role) = Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pg_catalog.to_regrole(pg_catalog.quote_ident($1))::oid",
        &[text_arg(publisher)],
    )?
    else {
        error!("topic: role {publisher} does not exist");
    };
    let queue = quote_qualified_identifier(schema_name, topic);
    as_role(role, || {
        Spi::run_with_args(
            &format!(
                "INSERT INTO {queue} (band, key, value, headers)
                 SELECT * FROM unnest($1, $2, $3, $4)"
            ),
            &[
                arg(bands, PgBuiltInOids::INT2ARRAYOID.oid()),
                arg(keys, PgBuiltInOids::TEXTARRAYOID.oid()),
                arg(payloads, PgBuiltInOids::JSONBARRAYOID.oid()),
                arg(headers, PgBuiltInOids::JSONBARRAYOID.oid()),
            ],
        )
    })
}

pub(crate) type Topic = (String, String);

/// The topics that have a delayed publish due, among the ones `filter` selects, by name. Each is one
/// probe of the index on `not_before`.
pub(crate) fn due_topics(filter: &str) -> spi::Result<Vec<Topic>> {
    Spi::connect(|client| {
        client
            .select(
                &format!(
                    "SELECT schema_name, topic FROM topic.topic_config c
                     WHERE {filter} AND (SELECT min(s.not_before) FROM topic.scheduled s
                         WHERE s.schema_name = c.schema_name AND s.topic = c.topic) <= now()
                     ORDER BY schema_name, topic"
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

/// One tick of the mover. The topics of `due`, which is sorted by name, take turns: the tick starts
/// after the topic that the last one ended with, gives each at most `per_topic` rows and all of them
/// together at most `total`. `move_rows` returns how many rows it moved, or None when it failed.
/// Returns the topics that got rows.
pub(crate) fn drain(
    due: &[Topic],
    last: &mut Option<Topic>,
    per_topic: i32,
    total: i32,
    mut move_rows: impl FnMut(&Topic, i32) -> Option<i32>,
) -> Vec<Topic> {
    let start = due.partition_point(|topic| Some(topic) <= last.as_ref());
    let mut left = total;
    let mut moved = Vec::new();
    for topic in due.iter().cycle().skip(start).take(due.len()) {
        if left <= 0 {
            break;
        }
        let rows = move_rows(topic, per_topic.min(left)).unwrap_or(0);
        if rows > 0 {
            left -= rows;
            moved.push(topic.clone());
        }
        *last = Some(topic.clone());
    }
    moved
}

/// What a stamper keeps between the ticks of its mover.
#[derive(Default)]
pub(crate) struct Mover {
    /// When to look for due topics again after an error, as `guarded` tells the log.
    list_after: Option<Instant>,
    retry_after: HashMap<Topic, Instant>,
    last: Option<Topic>,
}

impl Mover {
    /// What a stamper does before it stamps: it moves due delayed publishes, each topic in a
    /// transaction of its own, so a failing one never aborts stamping. Returns the topics that got
    /// rows.
    pub(crate) fn tick(&mut self, worker: &str, filter: &str) -> Vec<Topic> {
        let now = Instant::now();
        if self.list_after.is_some_and(|at| now < at) {
            return Vec::new();
        }
        let listed = guarded(worker, || in_transaction(|| due_topics(filter)));
        self.list_after = listed.is_none().then(|| now + Duration::from_secs(1));
        let mut due = listed.unwrap_or_default();
        self.retry_after.retain(|_, at| now < *at);
        due.retain(|topic| !self.retry_after.contains_key(topic));
        let retry_after = &mut self.retry_after;
        let (per_topic, total) = crate::scheduled_batches();
        drain(&due, &mut self.last, per_topic, total, |topic, limit| {
            let rows = guarded(worker, || in_transaction(|| move_topic(topic, limit)));
            if rows.is_none() {
                retry_after.insert(topic.clone(), Instant::now() + Duration::from_secs(1));
            }
            rows
        })
    }
}

fn move_topic(topic: &Topic, limit: i32) -> spi::Result<i32> {
    let moved = Spi::get_one_with_args::<i32>(
        "SELECT topic.move_scheduled($1, $2, $3)",
        &[
            text_arg(&topic.0),
            text_arg(&topic.1),
            arg(limit, PgBuiltInOids::INT4OID.oid()),
        ],
    )?;
    Ok(moved.unwrap_or_default())
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
pub(crate) mod tests {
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

    pub(crate) fn rows(table: &str) -> i64 {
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

    /// `drop` removes the topic `sh_q`. What share groups and delayed publish kept for it goes in the
    /// same transaction. The group stays, and starts again on a new topic of that name.
    fn assert_drop_removes_share_state(drop: &str) {
        queue("sh_q", 2, 6);
        acquire("sh_q", "a", 6);
        ack("sh_q", "a", r#"[{"band":0,"offset":0,"kind":"reject"}]"#);
        Spi::run(
            "SELECT topic.publish('public.sh_q', '{}', not_before => now() + interval '1 hour');
             INSERT INTO topic.scheduled_failed (id, schema_name, topic, band, not_before, published_by, error)
             SELECT id, schema_name, topic, band, not_before, published_by, 'x' FROM topic.scheduled",
        )
        .unwrap();
        let state = || {
            [
                rows("share_positions"),
                rows("share_records"),
                rows("share_dead"),
                rows("scheduled"),
                rows("scheduled_failed"),
                rows("share_groups"),
            ]
        };
        assert_eq!(state(), [2, 5, 1, 1, 1, 1]);
        Spi::run(drop).unwrap();
        assert_eq!(state(), [0, 0, 0, 0, 0, 1]);
        Spi::run(
            "SELECT topic.create_topic('public.sh_q', 1);
             SELECT topic.publish('public.sh_q', '{}');
             SELECT topic.stamp_topic('public', 'sh_q')",
        )
        .unwrap();
        assert_eq!(acquire("sh_q", "a", 6), ["0:0:1"]);
    }

    #[pg_test]
    fn drop_topic_removes_share_state() {
        assert_drop_removes_share_state("SELECT topic.drop_topic('public.sh_q')");
    }

    #[pg_test]
    fn drop_table_removes_share_state() {
        assert_drop_removes_share_state("DROP TABLE public.sh_q");
    }

    /// A tenant `pgt_g` with a one band topic, the group `jobs` and `records` stamped records.
    pub(crate) fn tenant_queue(records: i32) {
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
    fn share_group_name_takes_no_control_characters() {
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
    pub(crate) fn held(name: &str) {
        held_as("current_user", name);
    }

    fn held_as(owner: &str, name: &str) {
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
        if owner != "current_user" {
            Spi::run(&format!(
                "SELECT topic.grant_consume('public.sh_q', '{owner}'); SET LOCAL ROLE {owner}"
            ))
            .unwrap();
        }
        Spi::run(&format!(
            "SELECT topic.create_share_group($g${name}$g$, lock_duration => '1 hour');
             SELECT * FROM topic.share_acquire('public.sh_q', $g${name}$g$, 'a', 2);
             SELECT * FROM topic.share_ack('public.sh_q', $g${name}$g$, 'a', '[{{\"band\":0,\"offset\":1,\"kind\":\"release\"}}]');
             RESET ROLE"
        ))
        .unwrap();
    }

    pub(crate) fn retention() -> Option<String> {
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
        let me = one::<String>("SELECT quote_ident(current_user)").unwrap();
        assert!(
            warned.starts_with(&format!(
                "share group {me}.jobs holds 3 unfinished records past retention, which go to share_dead after "
            )),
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
        set_topic_hold("NULL");
        Spi::run("SELECT topic.set_share_max_hold('Mail jobs', NULL)").unwrap();
        assert_eq!(retention(), None);
        let me = one::<String>("SELECT quote_ident(current_user)").unwrap();
        assert_eq!(
            held_text(),
            format!("share group {me}.\"Mail jobs\" holds 3 unfinished records past retention")
        );
        assert_eq!(rows("share_dead"), 0);
    }

    fn set_topic_hold(hold: &str) {
        Spi::run(&format!(
            "SELECT topic.set_share_hold_limit('public.sh_q', {hold})"
        ))
        .unwrap();
    }

    /// The time the records held by `held` become dead letters, for a hold of `hold`.
    fn dies_after(hold: &str) -> String {
        one::<String>(&format!(
            "SELECT to_char((topic.partition_upper(pg_get_expr(relpartbound, oid)) + interval '1 minute'
                             + interval '{hold}') AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS \"UTC\"')
             FROM pg_class WHERE oid = 'public.sh_q_old'::regclass"
        ))
        .unwrap()
    }

    /// A consumer role that owns a group with no `max_hold` of its own.
    fn held_forever_by_a_consumer() {
        Spi::run("CREATE ROLE pgt_sh_hold").unwrap();
        held_as("pgt_sh_hold", "jobs");
        run_as(
            "pgt_sh_hold",
            "SELECT topic.set_share_max_hold('jobs', NULL)",
        );
    }

    #[pg_test]
    fn share_topic_limit_cuts_off_a_consumer_group_with_no_max_hold() {
        held_forever_by_a_consumer();
        set_topic_hold("'1 minute'");
        assert!(retention().is_some_and(|c| c.contains("DETACH PARTITION")));
        assert_eq!(
            dead(),
            Some("0:0:1:retention:1,0:1:1:retention:2,0:2:0:retention:3".into())
        );
    }

    #[pg_test]
    fn share_topic_limit_can_be_raised_and_lowered() {
        held_forever_by_a_consumer();
        assert_eq!(
            one::<String>(
                "SELECT max_share_hold::text FROM topic.topic_config WHERE topic = 'sh_q'"
            ),
            Some("7 days".into())
        );
        for hold in ["7 days", "1 hour", "1 day"] {
            set_topic_hold(&format!("'{hold}'"));
            assert_eq!(retention(), None);
            let text = held_text();
            assert!(text.ends_with(&dies_after(hold)), "{hold}: {text}");
        }
        assert_eq!(rows("share_dead"), 0);
        set_topic_hold("'1 minute'");
        assert!(retention().is_some_and(|c| c.contains("DETACH PARTITION")));
        assert_eq!(rows("share_dead"), 3);
    }

    #[pg_test]
    fn share_topic_limit_binds_the_groups_of_the_topic_owner() {
        held("jobs");
        set_topic_hold("'1 minute'");
        assert!(retention().is_some_and(|c| c.contains("DETACH PARTITION")));
        assert_eq!(rows("share_dead"), 3);
    }

    #[pg_test]
    fn share_group_max_hold_bounds_a_topic_with_no_limit() {
        held("jobs");
        set_topic_hold("NULL");
        Spi::run("SELECT topic.set_share_max_hold('jobs', '1 minute')").unwrap();
        assert!(retention().is_some_and(|c| c.contains("DETACH PARTITION")));
        assert_eq!(rows("share_dead"), 3);
    }

    #[pg_test]
    fn share_effective_hold_is_the_lower_of_both_limits() {
        Spi::run("SELECT topic.create_topic('public.sh_q', 1)").unwrap();
        let cases = [
            ("NULL", "NULL", "unlimited"),
            ("NULL", "'1 hour'", "01:00:00"),
            ("'1 hour'", "NULL", "01:00:00"),
            ("'1 hour'", "'2 hours'", "01:00:00"),
            ("'2 hours'", "'1 hour'", "01:00:00"),
        ];
        for (group, topic, effective) in cases {
            set_topic_hold(topic);
            let got = one::<String>(&format!(
                "SELECT coalesce(topic.share_max_hold('public', 'sh_q', {group})::text, 'unlimited')"
            ));
            assert_eq!(
                got.as_deref(),
                Some(effective),
                "group {group}, topic {topic}"
            );
        }
    }

    #[pg_test]
    fn share_topic_limit_is_set_by_the_topic_owner_only() {
        consumer_group(1);
        let set = "SELECT topic.set_share_hold_limit('pgt_g.j_q', '1 hour')";
        refused("pgt_g_jobs", set, "is not a member of");
        assert_eq!(error_as("pgt_g", set), None);
        assert_eq!(
            one::<String>(
                "SELECT max_share_hold::text FROM topic.topic_config WHERE topic = 'j_q'"
            ),
            Some("01:00:00".into())
        );
    }

    /// The tenant `pgt_d` with the topic `pgt_d.j_q` and the publisher `pgt_d_pub`.
    fn publisher_topic() {
        tenant("pgt_d");
        Spi::run(
            "CREATE ROLE pgt_d_pub;
             GRANT USAGE ON SCHEMA pgt_d TO pgt_d_pub;
             SET LOCAL ROLE pgt_d;
             SELECT topic.create_topic('pgt_d.j_q', 1);
             SELECT topic.grant_publish('pgt_d.j_q', 'pgt_d_pub');
             RESET ROLE",
        )
        .unwrap();
    }

    /// Delayed publishes by `role`, one for each key, all due at once after the call.
    fn schedule(role: &str, topic: &str, keys: &[&str]) {
        Spi::run(&format!("SET LOCAL ROLE {role}")).unwrap();
        for key in keys {
            Spi::run(&format!(
                "SELECT topic.publish('{topic}', '{{}}', '{key}', not_before => now() + interval '1 hour')"
            ))
            .unwrap();
        }
        Spi::run("RESET ROLE; UPDATE topic.scheduled SET not_before = now()").unwrap();
    }

    fn moved(schema: &str, table: &str) -> Option<i32> {
        one::<i32>(&format!(
            "SELECT topic.move_scheduled('{schema}', '{table}')"
        ))
    }

    fn keys(table: &str) -> String {
        one::<String>(&format!(
            "SELECT coalesce(string_agg(key, ',' ORDER BY seq), '') FROM {table}"
        ))
        .unwrap_or_default()
    }

    fn failed() -> String {
        one::<String>(
            "SELECT coalesce(string_agg(key || '|' || published_by || '|' || error, ';' ORDER BY id), '')
             FROM topic.scheduled_failed",
        )
        .unwrap_or_default()
    }

    #[pg_test]
    fn scheduled_row_is_inserted_as_its_publisher() {
        publisher_topic();
        Spi::run(
            "CREATE FUNCTION pgt_d.who() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN NEW.headers := to_jsonb(current_user::text); RETURN NEW; END $$;
             CREATE TRIGGER who BEFORE INSERT ON pgt_d.j_q FOR EACH ROW EXECUTE FUNCTION pgt_d.who();
             ALTER TABLE pgt_d.j_q ENABLE ROW LEVEL SECURITY;
             CREATE POLICY only_ok ON pgt_d.j_q TO pgt_d_pub WITH CHECK (key LIKE 'ok%')",
        )
        .unwrap();
        schedule("pgt_d_pub", "pgt_d.j_q", &["ok1", "bad", "ok2"]);
        assert_eq!(moved("pgt_d", "j_q"), Some(3));
        assert_eq!(keys("pgt_d.j_q"), "ok1,ok2");
        assert_eq!(
            one::<String>(
                "SELECT string_agg(published_by || ':' || (headers #>> '{}'), ',') FROM pgt_d.j_q"
            ),
            Some("pgt_d_pub:pgt_d_pub,pgt_d_pub:pgt_d_pub".into())
        );
        let failure = failed();
        assert!(
            failure.starts_with("bad|pgt_d_pub|") && failure.contains("row-level security"),
            "{failure}"
        );
    }

    #[pg_test]
    fn scheduled_row_of_a_revoked_publisher_is_not_inserted() {
        publisher_topic();
        schedule("pgt_d_pub", "pgt_d.j_q", &["a"]);
        Spi::run("REVOKE INSERT ON pgt_d.j_q FROM pgt_d_pub; REVOKE INSERT (band, key, value, headers) ON pgt_d.j_q FROM pgt_d_pub")
            .unwrap();
        assert_eq!(moved("pgt_d", "j_q"), Some(1));
        assert_eq!(keys("pgt_d.j_q"), "");
        assert!(failed().contains("permission denied"), "{}", failed());
        assert_eq!(rows("scheduled"), 0);
    }

    #[pg_test]
    fn scheduled_row_that_fails_does_not_block_the_topic() {
        publisher_topic();
        Spi::run(
            "CREATE FUNCTION pgt_d.check_key() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN IF NEW.key = 'bad' THEN RAISE 'no bad keys'; END IF; RETURN NEW; END $$;
             CREATE TRIGGER check_key BEFORE INSERT ON pgt_d.j_q FOR EACH ROW EXECUTE FUNCTION pgt_d.check_key()",
        )
        .unwrap();
        schedule("pgt_d_pub", "pgt_d.j_q", &["a", "bad", "c"]);
        assert_eq!(moved("pgt_d", "j_q"), Some(3));
        assert_eq!(keys("pgt_d.j_q"), "a,c");
        assert_eq!(failed(), "bad|pgt_d_pub|no bad keys");
        assert_eq!(
            one::<bool>("SELECT not_before <= failed_at FROM topic.scheduled_failed"),
            Some(true)
        );
        assert_eq!(
            one::<i64>("SELECT scheduled_failed FROM topic.health() WHERE topic = 'j_q'"),
            Some(1)
        );
    }

    /// A trigger on `pgt_d.j_q` that raises `raise` for the key `bad`.
    fn refuse_bad(raise: &str) {
        Spi::run(&format!(
            "CREATE FUNCTION pgt_d.refuse() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN IF NEW.key = 'bad' THEN {raise}; END IF; RETURN NEW; END $$;
             CREATE TRIGGER refuse BEFORE INSERT ON pgt_d.j_q FOR EACH ROW EXECUTE FUNCTION pgt_d.refuse()"
        ))
        .unwrap();
    }

    fn assert_bad_row_fails_alone(raise: &str) {
        publisher_topic();
        refuse_bad(raise);
        schedule("pgt_d_pub", "pgt_d.j_q", &["a", "bad", "c"]);
        assert_eq!(moved("pgt_d", "j_q"), Some(3));
        assert_eq!(keys("pgt_d.j_q"), "a,c");
        assert!(failed().starts_with("bad|"), "{}", failed());
    }

    #[pg_test]
    fn scheduled_row_with_a_lasting_error_of_a_retry_class_fails_alone() {
        assert_bad_row_fails_alone("RAISE EXCEPTION 'never ready' USING ERRCODE = '55000'");
    }

    #[pg_test]
    fn scheduled_row_with_the_text_of_a_missing_partition_fails_alone() {
        assert_bad_row_fails_alone(
            "RAISE EXCEPTION 'no partition of relation here' USING ERRCODE = '23514'",
        );
    }

    #[pg_test]
    fn scheduled_row_stays_while_the_topic_has_no_partition() {
        publisher_topic();
        schedule("pgt_d_pub", "pgt_d.j_q", &["a"]);
        Spi::run(
            "DO $$ DECLARE p regclass; BEGIN
               FOR p IN SELECT inhrelid::regclass FROM pg_inherits WHERE inhparent = 'pgt_d.j_q'::regclass LOOP
                 EXECUTE format('DROP TABLE %s', p);
               END LOOP;
             END $$",
        )
        .unwrap();
        let error = error_of("SELECT topic.move_scheduled('pgt_d', 'j_q')").unwrap_or_default();
        assert!(error.contains("no partition of relation"), "{error}");
        assert_eq!([rows("scheduled"), rows("scheduled_failed")], [1, 0]);
    }

    #[pg_test]
    fn scheduled_row_stays_after_an_error_that_will_pass() {
        publisher_topic();
        Spi::run(
            "CREATE FUNCTION pgt_d.retry() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'try again' USING ERRCODE = '40001'; END $$;
             CREATE TRIGGER retry BEFORE INSERT ON pgt_d.j_q FOR EACH ROW EXECUTE FUNCTION pgt_d.retry()",
        )
        .unwrap();
        schedule("pgt_d_pub", "pgt_d.j_q", &["a"]);
        let error = error_of("SELECT topic.move_scheduled('pgt_d', 'j_q')");
        assert!(error.as_deref().is_some_and(|e| e.contains("try again")));
        assert_eq!((rows("scheduled"), failed()), (1, String::new()));
    }

    #[pg_test]
    fn scheduled_publish_is_held_back_like_an_immediate_one() {
        publisher_topic();
        schedule("pgt_d_pub", "pgt_d.j_q", &["a"]);
        Spi::run("UPDATE topic.topic_config SET backlog_age = interval '1 hour'").unwrap();
        assert_eq!(moved("pgt_d", "j_q"), Some(0));
        assert_eq!((rows("scheduled"), keys("pgt_d.j_q")), (1, String::new()));
        let publish = error_of(
            "SELECT topic.publish('pgt_d.j_q', '{}', not_before => now() + interval '1 hour')",
        );
        assert!(
            publish
                .as_deref()
                .is_some_and(|e| e.contains("max_backlog_age")),
            "{publish:?}"
        );
        Spi::run("UPDATE topic.topic_config SET backlog_age = '0'").unwrap();
        assert_eq!(moved("pgt_d", "j_q"), Some(1));
    }

    #[pg_test]
    fn scheduled_publish_is_cancelled_by_its_publisher_or_the_topic_owner() {
        publisher_topic();
        Spi::run("CREATE ROLE pgt_d_other").unwrap();
        schedule("pgt_d_pub", "pgt_d.j_q", &["a", "b", "c"]);
        let id = |key: &str| {
            one::<i64>(&format!(
                "SELECT id FROM topic.scheduled WHERE key = '{key}'"
            ))
            .unwrap()
        };
        let (a, b, c) = (id("a"), id("b"), id("c"));
        let cancel = |role: &str, id: i64| {
            Spi::run(&format!("SET LOCAL ROLE {role}")).unwrap();
            let done = one::<bool>(&format!("SELECT topic.cancel_scheduled({id})"));
            Spi::run("RESET ROLE").unwrap();
            done
        };
        assert_eq!(cancel("pgt_d_other", a), Some(false));
        assert_eq!(cancel("pgt_d_pub", a), Some(true));
        Spi::run("SET LOCAL ROLE pgt_d").unwrap();
        let seen = rows("scheduled");
        Spi::run("RESET ROLE").unwrap();
        assert_eq!((seen, cancel("pgt_d", b)), (2, Some(true)));
        Spi::run("REVOKE INSERT (band, key, value, headers) ON pgt_d.j_q FROM pgt_d_pub; REVOKE INSERT ON pgt_d.j_q FROM pgt_d_pub").unwrap();
        assert_eq!(moved("pgt_d", "j_q"), Some(1));
        assert_eq!(cancel("pgt_d_other", c), Some(false));
        assert_eq!(cancel("pgt_d", c), Some(true));
        assert_eq!([rows("scheduled"), rows("scheduled_failed")], [0, 0]);
    }

    #[pg_test]
    fn health_counts_the_delayed_publishes_that_are_due() {
        publisher_topic();
        schedule("pgt_d_pub", "pgt_d.j_q", &["a", "b"]);
        Spi::run(
            "UPDATE topic.scheduled SET not_before = now() - interval '5 minutes' WHERE key = 'a';
             SELECT topic.publish('pgt_d.j_q', '{}', not_before => now() + interval '1 hour')",
        )
        .unwrap();
        assert_eq!(
            one::<String>(
                "SELECT scheduled_due || '|' || (scheduled_overdue_age = interval '5 minutes')
                 FROM topic.health() WHERE topic = 'j_q'"
            ),
            Some("2|true".into())
        );
    }

    #[pg_test]
    fn scheduled_rows_are_found_through_the_index() {
        Spi::run(
            "SELECT topic.create_topic('public.big_q', 1);
             INSERT INTO topic.scheduled (schema_name, topic, band, not_before)
             SELECT 'public', 'big_q', 0, now() + interval '1 day' FROM generate_series(1, 50000);
             INSERT INTO topic.scheduled (schema_name, topic, band, not_before)
             SELECT 'public', 'big_q', 0, now() FROM generate_series(1, 100);
             ANALYZE topic.scheduled",
        )
        .unwrap();
        let plan = Spi::connect(|client| {
            client
                .select(
                    "EXPLAIN SELECT x.id FROM topic.scheduled x
                     WHERE x.schema_name = 'public' AND x.topic = 'big_q' AND x.not_before <= now()
                     ORDER BY x.not_before, x.id LIMIT 500 FOR UPDATE SKIP LOCKED",
                    None,
                    &[],
                )
                .unwrap()
                .map(|row| row.get::<String>(1).unwrap().unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n")
        });
        assert!(plan.contains("scheduled_due"), "{plan}");
        let scans = "SELECT pg_catalog.pg_stat_get_xact_numscans('topic.scheduled'::regclass)";
        let before = one::<i64>(scans);
        assert_eq!(
            crate::share::due_topics("true").unwrap(),
            [("public".to_string(), "big_q".to_string())]
        );
        assert_eq!(moved("public", "big_q"), Some(100));
        assert_eq!(one::<i64>(scans), before);
    }

    #[pg_test]
    fn scheduled_topics_take_turns() {
        let key = |t: &str| ("public".to_string(), t.to_string());
        let due = [key("a"), key("b"), key("c")];
        let mut left =
            std::collections::HashMap::from([(key("a"), 20), (key("b"), 20), (key("c"), 3)]);
        let mut last = None;
        let mut tick = || {
            let mut took = Vec::new();
            crate::share::drain(&due, &mut last, 4, 6, |k, limit| {
                let n = limit.min(left[k]);
                *left.get_mut(k).unwrap() -= n;
                took.push(format!("{}{n}", k.1));
                Some(n)
            });
            took.join(" ")
        };
        assert_eq!(tick(), "a4 b2");
        assert_eq!(tick(), "c3 a3");
        assert_eq!(tick(), "b4 c0 a2");
    }

    /// `tenant_queue`, the role `pgt_g_jobs`, which may consume the topic, owns no topic and owns the
    /// group `mail`, and its member `pgt_g_w`.
    pub(crate) fn consumer_group(records: i32) {
        tenant_queue(records);
        Spi::run(
            "CREATE ROLE pgt_g_jobs; CREATE ROLE pgt_g_w; GRANT pgt_g_jobs TO pgt_g_w;
             GRANT USAGE ON SCHEMA pgt_g TO pgt_g_jobs;
             SET LOCAL ROLE pgt_g;
             SELECT topic.grant_consume('pgt_g.j_q', 'pgt_g_jobs');
             SET LOCAL ROLE pgt_g_jobs;
             SELECT topic.create_share_group('mail');
             RESET ROLE;
             RESET row_security",
        )
        .unwrap();
    }

    pub(crate) fn run_as(role: &str, sql: &str) {
        Spi::run(&format!("SET LOCAL ROLE {role}; {sql}; RESET ROLE")).unwrap();
    }

    /// The first column of `sql` run as `role`.
    pub(crate) fn one_as<T: FromDatum + IntoDatum>(role: &str, sql: &str) -> Option<T> {
        Spi::run(&format!("SET LOCAL ROLE {role}")).unwrap();
        let got = one::<T>(sql);
        Spi::run("RESET ROLE").unwrap();
        got
    }

    fn count_as(role: &str, sql: &str) -> Option<i64> {
        one_as(role, sql)
    }

    fn taken(group: &str) -> String {
        format!("SELECT count(*) FROM topic.share_acquire('pgt_g.j_q', '{group}', 'm')")
    }

    fn reject(group: &str, offset: i64) -> String {
        format!(
            "SELECT * FROM topic.share_ack('pgt_g.j_q', '{group}', 'm',
                 '[{{\"band\":0,\"offset\":{offset},\"kind\":\"reject\"}}]')"
        )
    }

    fn hide_offset_one() {
        Spi::run(
            "ALTER TABLE pgt_g.j_q ENABLE ROW LEVEL SECURITY;
             CREATE POLICY all_but_one ON pgt_g.j_q FOR SELECT TO pgt_g_jobs USING (log_offset <> 1)",
        )
        .unwrap();
    }

    pub(crate) fn record_states() -> Option<String> {
        one::<String>(
            "SELECT string_agg(log_offset || ':' || state || ':' || delivery_count, ',' ORDER BY log_offset)
             FROM topic.share_records",
        )
    }

    #[pg_test]
    fn share_group_owner_needs_consume_rights_only() {
        consumer_group(2);
        assert_eq!(count_as("pgt_g_w", &taken("mail")), Some(2));
        run_as("pgt_g_w", &reject("mail", 0));
        assert_eq!(
            count_as("pgt_g_w", "SELECT count(*) FROM topic.share_dead"),
            Some(1)
        );
    }

    #[pg_test]
    fn share_group_owner_without_consume_rights_is_refused() {
        consumer_group(2);
        // The member keeps its own right to read: the owner of the group has lost it.
        Spi::run(
            "GRANT SELECT ON pgt_g.j_q TO pgt_g_w; GRANT USAGE ON SCHEMA pgt_g TO pgt_g_w;
             REVOKE SELECT ON pgt_g.j_q FROM pgt_g_jobs",
        )
        .unwrap();
        for sql in [
            taken("mail"),
            reject("mail", 0),
            "SELECT * FROM topic.share_lag('pgt_g.j_q', 'mail')".into(),
        ] {
            refused("pgt_g_w", &sql, "the owner of share group");
        }
    }

    #[pg_test]
    fn share_group_without_consume_rights_holds_no_retention() {
        Spi::run("CREATE ROLE pgt_h").unwrap();
        held_as("pgt_h", "jobs");
        assert_eq!(retention(), None);
        assert!(
            held_text().contains("pgt_h.jobs holds 3"),
            "{}",
            held_text()
        );
        Spi::run("REVOKE SELECT ON public.sh_q FROM pgt_h").unwrap();
        assert!(retention().is_some_and(|c| c.contains("DETACH PARTITION")));
        assert_eq!(held_text(), "");
        assert_eq!(rows("share_dead"), 0);
    }

    #[pg_test]
    fn share_record_of_a_deleted_row_is_dead_lettered() {
        queue("sh_q", 1, 3);
        acquire("sh_q", "a", 0);
        Spi::run("DELETE FROM public.sh_q WHERE log_offset = 1").unwrap();
        assert_eq!(acquire("sh_q", "a", 10), ["0:0:1", "0:2:1"]);
        assert_eq!(record_states(), Some("0:acquired:1,2:acquired:1".into()));
        assert_eq!(
            one::<String>(
                "SELECT string_agg(log_offset || ':' || delivery_count || ':' || reason || ':' || (value IS NULL), ',')
                 FROM topic.share_dead"
            ),
            Some("1:0:missing:true".into())
        );
        let requeue = error_of("SELECT topic.share_requeue('public.sh_q', 'jobs', 0, 1)");
        assert!(requeue.is_some_and(|e| e.contains("has no payload")));
    }

    #[pg_test]
    fn share_record_hidden_by_row_security_is_given_back_untouched() {
        consumer_group(3);
        hide_offset_one();
        assert_eq!(count_as("pgt_g_w", &taken("mail")), Some(2));
        assert_eq!(
            record_states(),
            Some("0:acquired:1,1:available:0,2:acquired:1".into())
        );
        assert_eq!(rows("share_dead"), 0);
    }

    #[pg_test]
    fn share_record_is_kept_while_retention_detaches() {
        queue("sh_q", 1, 2);
        acquire("sh_q", "a", 0);
        Spi::run(
            "DELETE FROM public.sh_q WHERE log_offset = 1;
             UPDATE topic.topic_config SET detaching = 'public.sh_q'::regclass WHERE topic = 'sh_q'",
        )
        .unwrap();
        assert_eq!(acquire("sh_q", "a", 10), ["0:0:1"]);
        assert_eq!(record_states(), Some("0:acquired:1,1:available:0".into()));
        assert_eq!(rows("share_dead"), 0);
    }

    #[pg_test]
    fn share_dead_letters_are_hidden_from_a_reader_under_row_security() {
        consumer_group(3);
        hide_offset_one();
        // share_claim takes records without reading them, so a member can reject a row it cannot see.
        run_as(
            "pgt_g_w",
            "SELECT * FROM topic.share_claim('pgt_g.j_q', 'mail', 'm', 10)",
        );
        run_as("pgt_g_w", &reject("mail", 1));
        assert_eq!(rows("share_dead"), 1);
        assert_eq!(
            count_as("pgt_g_w", "SELECT count(*) FROM topic.share_dead"),
            Some(0)
        );
        assert_eq!(
            count_as("pgt_g", "SELECT count(*) FROM topic.share_dead"),
            Some(1)
        );
    }

    #[pg_test]
    fn share_group_names_are_scoped_to_their_owner() {
        consumer_group(2);
        run_as("pgt_g_jobs", "SELECT topic.create_share_group('jobs')");
        assert_eq!(count_as("pgt_g_w", &taken("jobs")), Some(2));
        assert_eq!(count_as("pgt_g", &taken("jobs")), Some(2));
        Spi::run("GRANT pgt_g TO pgt_g_w").unwrap();
        let ambiguous = error_as("pgt_g_w", &taken("jobs")).unwrap_or_default();
        assert!(
            ambiguous.contains("pgt_g.jobs, pgt_g_jobs.jobs"),
            "{ambiguous}"
        );
        run_as("pgt_g_w", &reject("pgt_g_jobs.jobs", 0));
        assert_eq!(
            one::<String>("SELECT string_agg(owner_role::text, ',') FROM topic.share_dead"),
            Some("pgt_g_jobs".into())
        );
    }

    #[pg_test]
    fn share_group_of_another_owner_is_refused_by_qualified_name() {
        consumer_group(2);
        for sql in [
            taken("pgt_g.jobs"),
            "SELECT topic.drop_share_group('pgt_g.jobs')".into(),
            "SELECT topic.share_release_member('pgt_g.jobs', 'm')".into(),
        ] {
            refused("pgt_g_w", &sql, "GROUP_AUTHORIZATION_FAILED");
        }
    }

    #[pg_test]
    fn share_requeue_takes_the_qualified_name_of_any_group() {
        consumer_group(2);
        run_as("pgt_g_jobs", "SELECT topic.create_share_group('jobs')");
        for role in ["pgt_g", "pgt_g_w"] {
            run_as(role, &taken("jobs"));
            run_as(role, &reject("jobs", 0));
        }
        let requeue =
            |group: &str| format!("SELECT topic.share_requeue('pgt_g.j_q', '{group}', 0, 0)");
        refused("pgt_g", &requeue("jobs"), "names more than one share group");
        assert_eq!(error_as("pgt_g", &requeue("pgt_g_jobs.jobs")), None);
        assert_eq!(
            one::<String>("SELECT string_agg(owner_role::text, ',') FROM topic.share_dead"),
            Some("pgt_g".into())
        );
    }

    #[pg_test]
    fn share_dead_letters_of_a_batch_are_one_insert() {
        held("jobs");
        Spi::run(
            "CREATE SEQUENCE public.inserts;
             CREATE FUNCTION public.count_insert() RETURNS trigger LANGUAGE plpgsql AS
                 $$ BEGIN PERFORM nextval('public.inserts'); RETURN NULL; END $$;
             CREATE TRIGGER count_insert AFTER INSERT ON topic.share_dead
                 FOR EACH STATEMENT EXECUTE FUNCTION public.count_insert();
             SELECT topic.set_share_max_hold('jobs', '1 minute')",
        )
        .unwrap();
        retention();
        assert_eq!(rows("share_dead"), 3);
        assert_eq!(one::<i64>("SELECT last_value FROM public.inserts"), Some(1));
    }

    #[pg_test]
    fn share_backlog_leaves_out_records_below_the_oldest_offset() {
        queue("sh_q", 1, 3);
        acquire("sh_q", "a", 0);
        Spi::run("UPDATE topic.topic_band_position SET oldest_offset = 2").unwrap();
        assert_eq!(
            one::<i64>("SELECT sum(available)::bigint FROM topic.share_backlog"),
            Some(1)
        );
    }

    #[pg_test]
    fn share_partition_upper_reads_the_bound() {
        assert_eq!(
            one::<bool>(
                "SELECT topic.partition_upper(
                     'FOR VALUES FROM (''2026-01-01 00:00:00+00'') TO (''2026-01-02 00:00:00+00'')')
                     = '2026-01-02 00:00:00+00'
                 AND topic.partition_upper('DEFAULT') IS NULL"
            ),
            Some(true)
        );
    }
}
