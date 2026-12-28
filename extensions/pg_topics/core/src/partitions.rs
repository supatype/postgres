use postgres::{Client, Config, Error, NoTls};

pub fn connect(socket_dir: &str, port: u16, user: &str, dbname: &str) -> Result<Client, Error> {
    let mut client = Config::new()
        .host_path(socket_dir)
        .port(port)
        .user(user)
        .dbname(dbname)
        .application_name("pg_topics partition worker")
        .connect(NoTls)?;
    client.batch_execute("SET search_path = pg_catalog, pg_temp; SET lock_timeout = '1s'")?;
    Ok(client)
}

pub fn message(e: &Error) -> String {
    e.as_db_error()
        .map_or_else(|| e.to_string(), |db| db.message().to_string())
}

fn retention(client: &mut Client, schema: &str, topic: &str) -> Result<(), Error> {
    while let Some(ddl) = client
        .query_one("SELECT topic.retention_next($1, $2)", &[&schema, &topic])?
        .get::<_, Option<String>>(0)
    {
        if let Err(e) = client.batch_execute(&ddl) {
            client.execute(
                "UPDATE topic.topic_config t SET detaching = NULL
                 WHERE t.schema_name = $1 AND t.topic = $2
                 AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits h
                                 WHERE h.inhrelid = t.detaching AND h.inhdetachpending)",
                &[&schema, &topic],
            )?;
            return Err(e);
        }
    }
    Ok(())
}

/// Rows that one transaction deletes from topic.share_dead, and the most of them for a topic in a tick.
/// The rest waits for the next tick, so one topic does not keep the others waiting.
const DEAD_LETTER_BATCH: i32 = 1000;
const DEAD_LETTER_BATCHES: usize = 10;

fn expire_dead_letters(client: &mut Client, schema: &str, topic: &str) -> Result<(), Error> {
    for _ in 0..DEAD_LETTER_BATCHES {
        let deleted: i32 = client
            .query_one(
                "SELECT topic.share_dead_expire($1, $2, $3)",
                &[&schema, &topic, &DEAD_LETTER_BATCH],
            )?
            .get(0);
        if deleted < DEAD_LETTER_BATCH {
            break;
        }
    }
    Ok(())
}

fn duplicates(client: &mut Client, schema: &str, topic: &str) -> Result<Vec<String>, Error> {
    Ok(client
        .query(
            "SELECT band, log_offset, copies FROM topic.check_duplicates($1, $2, true)",
            &[&schema, &topic],
        )?
        .iter()
        .map(|row| {
            format!(
                "{schema}.{topic} band {} has {} rows with log_offset {}",
                row.get::<_, i16>(0),
                row.get::<_, i64>(2),
                row.get::<_, i64>(1)
            )
        })
        .collect())
}

fn report(
    client: &Client,
    warn: &mut dyn FnMut(String),
    what: &str,
    result: Result<(), Error>,
) -> Result<(), Error> {
    match result {
        Err(e) if client.is_closed() => Err(e),
        Err(e) => {
            warn(format!("{what}: {}", message(&e)));
            Ok(())
        }
        Ok(()) => Ok(()),
    }
}

pub fn tick(client: &mut Client, sweep: bool, warn: &mut dyn FnMut(String)) -> Result<(), Error> {
    let result = topics_tick(client, sweep, warn);
    report(client, warn, "tick", result)
}

fn topics_tick(
    client: &mut Client,
    sweep: bool,
    warn: &mut dyn FnMut(String),
) -> Result<(), Error> {
    // Between a restart on a new build and the update of the extension, the catalogue has no
    // topic.share_dead_expire. The stamper runs that update or logs why not, so nothing is said here.
    let found = client.query_one(
        "SELECT EXISTS (SELECT FROM pg_catalog.pg_extension WHERE extname = 'pg_topics'),
                pg_catalog.to_regprocedure('topic.share_dead_expire(text, text, integer)') IS NOT NULL",
        &[],
    )?;
    let (installed, expire): (bool, bool) = (found.get(0), found.get(1));
    if !installed {
        return Ok(());
    }
    let steps = Steps { expire, sweep };
    let topics = client.query(
        "SELECT schema_name, topic FROM topic.topic_config ORDER BY schema_name, topic",
        &[],
    )?;
    for row in topics {
        topic_tick(client, row.get(0), row.get(1), &steps, warn)?;
    }
    let expired = client
        .execute("SELECT topic.expire_groups()", &[])
        .map(drop);
    report(client, warn, "group expiry", expired)?;
    let reaped = client.execute("SELECT topic.reap()", &[]).map(drop);
    report(client, warn, "reap", reaped)
}

/// The steps of a tick that not every tick has.
struct Steps {
    /// Delete the dead letters past the retention.
    expire: bool,
    /// Look for duplicate offsets.
    sweep: bool,
}

/// What a tick does for one topic. Each step that fails is reported, and the next one still runs.
fn topic_tick(
    client: &mut Client,
    schema: &str,
    topic: &str,
    steps: &Steps,
    warn: &mut dyn FnMut(String),
) -> Result<(), Error> {
    let name = format!("{schema}.{topic}");
    let created = client
        .execute(
            "SELECT topic.ensure_partitions($1, $2, 3)",
            &[&schema, &topic],
        )
        .map(drop);
    report(client, warn, &format!("{name} partition creation"), created)?;
    let retained = retention(client, schema, topic);
    report(client, warn, &format!("{name} retention"), retained)?;
    if steps.expire {
        let expired = expire_dead_letters(client, schema, topic);
        report(client, warn, &format!("{name} dead letter expiry"), expired)?;
    }
    if steps.sweep {
        let swept = duplicates(client, schema, topic).map(|found| {
            for line in found {
                warn(format!("duplicate offset: {line}"));
            }
        });
        report(client, warn, &format!("{name} duplicate check"), swept)?;
    }
    Ok(())
}
