use std::time::{Duration, Instant};

use pgrx::prelude::*;
use pgrx::spi;

use crate::{guarded, in_transaction, read_one, AUTO_UPGRADE};

/// Brings the catalogue of this database to the version of the library. A restart on a new build loads
/// the library only: until `ALTER EXTENSION pg_topics UPDATE` runs, the workers of the new version look
/// for tables and functions that are not there. One worker of a database does this, so no two race.
#[derive(Default)]
pub(crate) struct Upgrader {
    done: bool,
    retry_at: Option<Instant>,
    told: bool,
}

impl Upgrader {
    /// The workers start on a primary only, so the catalogue can always be written here.
    pub(crate) fn tick(&mut self, worker: &str) {
        if self.done || self.retry_at.is_some_and(|at| Instant::now() < at) {
            return;
        }
        self.retry_at = Some(Instant::now() + Duration::from_secs(60));
        let Some(versions) = guarded(worker, || in_transaction(versions)) else {
            return;
        };
        // The library cannot change under a running server, and an extension created now is created at
        // the library's version, so a database that needs nothing at the start needs nothing later.
        let Some((installed, available)) = versions.filter(|(i, a)| i != a) else {
            self.done = true;
            return;
        };
        if !AUTO_UPGRADE.get() {
            if !std::mem::replace(&mut self.told, true) {
                warning!(
                    "pg_topics {worker}: the extension is at version {installed} and the library is {available}, and pg_topics.auto_upgrade is off. Run ALTER EXTENSION pg_topics UPDATE."
                );
            }
            return;
        }
        let failure = in_transaction(update);
        match failure {
            None => {
                log!("pg_topics {worker}: updated the extension from version {installed} to {available}");
                self.done = true;
            }
            Some(why) => warning!(
                "pg_topics {worker}: could not update the extension from version {installed} to {available}: {why}. The {worker} tries again in 60 s. Until then what {available} adds is missing, and its workers can report errors."
            ),
        }
    }
}

/// The installed version and the library's. None when the extension is not in this database.
fn versions() -> spi::Result<Option<(String, String)>> {
    let (installed, available) = Spi::connect(|client| {
        client
            .select(
                "SELECT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_topics'),
                        (SELECT default_version::text FROM pg_catalog.pg_available_extensions WHERE name = 'pg_topics')",
                Some(1),
                &[],
            )?
            .first()
            .get_two::<String, String>()
    })?;
    Ok(installed.zip(available))
}

/// Runs the update, and returns why it failed. The block takes a failed update back, so the
/// transaction can still commit. The update locks topic.topic_config against every publisher, so it
/// gives up after 5 s rather than queue them behind a long transaction.
fn update() -> spi::Result<Option<String>> {
    Spi::run(
        "SET LOCAL lock_timeout = '5s';
         SELECT pg_catalog.set_config('pg_topics.upgrade_error', '', true);
         DO $upgrade$ BEGIN
             ALTER EXTENSION pg_topics UPDATE;
         EXCEPTION WHEN OTHERS THEN
             PERFORM pg_catalog.set_config('pg_topics.upgrade_error', SQLERRM, true);
         END $upgrade$",
    )?;
    read_one::<String>(
        "SELECT nullif(pg_catalog.current_setting('pg_topics.upgrade_error', true), '')",
        vec![],
    )
}
