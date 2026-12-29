//! Restarts a standby that comes back after losing its primary.
//!
//! While a standby is away the primary carries on alone, so what it confirms then is on one server only.
//! A failover manager that lists a standby as synchronous again as soon as it answers can promote it
//! before it has caught up, and those commits are lost. Managers do check a standby that starts, so a
//! standby that was away stops its server at the first contact and goes through that check again.
//! Whatever runs the server has to start it again, so this is off unless a setting asks for it.

use std::ffi::CStr;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use pgrx::bgworkers::{
    BackgroundWorker, BackgroundWorkerBuilder, BgWorkerStartTime, SignalWakeFlags,
};
use pgrx::prelude::*;

use crate::{stop_on_sigterm, wait_latch, STANDBY_RESTART_AFTER};

const TICK: Duration = Duration::from_secs(1);
/// How long a standby uses the address it looked up. It cannot look one up while it is cut off.
const ADDRESS_AGE: Duration = Duration::from_secs(60);

pub(crate) fn register() {
    if STANDBY_RESTART_AFTER.get() == 0 {
        return;
    }
    BackgroundWorkerBuilder::new("pg_topics standby watcher")
        .set_type("pg_topics standby watcher")
        .set_library("pg_topics")
        .set_function("pg_topics_standby_main")
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .load();
}

/// When this standby last reached its primary. None until the first time: a server that has just
/// started is still held by its manager's own check.
#[derive(Default)]
struct Contact {
    last: Option<Instant>,
}

impl Contact {
    /// Records one look at the primary. True when it answers again after `limit` or longer.
    fn returned(&mut self, reached: bool, now: Instant, limit: Duration) -> bool {
        if !reached {
            return false;
        }
        let last = self.last.replace(now);
        last.is_some_and(|last| now.duration_since(last) >= limit)
    }
}

/// The primary's address, kept fresh while the standby streams from it.
#[derive(Default)]
struct Primary {
    address: Option<SocketAddr>,
    looked_up: Option<Instant>,
}

impl Primary {
    /// Whether the primary answers: the WAL receiver streams, or its port accepts a connection. The
    /// port answers seconds before streaming resumes, which can wait on an archive first.
    fn reached(&mut self) -> bool {
        if streaming() {
            self.refresh();
            return true;
        }
        self.address
            .is_some_and(|address| TcpStream::connect_timeout(&address, TICK).is_ok())
    }

    fn refresh(&mut self) {
        if self.looked_up.is_some_and(|at| at.elapsed() < ADDRESS_AGE) {
            return;
        }
        self.looked_up = Some(Instant::now());
        let found = sender().and_then(|sender| sender.to_socket_addrs().ok()?.next());
        self.address = found.or(self.address);
    }
}

/// Whether the WAL receiver is connected. PostgreSQL calls it streaming from before it dials, so the state
/// alone also holds for an attempt that is failing.
fn streaming() -> bool {
    // SAFETY: WalRcv points into shared memory for the life of the server, and each field is one word.
    unsafe {
        let receiver = pg_sys::WalRcv;
        (*receiver).ready_to_display
            && (*receiver).walRcvState == pg_sys::WalRcvState::WALRCV_STREAMING
    }
}

/// The host and port the WAL receiver is connected to; None for a Unix socket.
fn sender() -> Option<(String, u16)> {
    // SAFETY: as in `streaming`. The receiver writes the host once per connection, before it streams, and
    // the array always ends in a zero. One read during a reconnect fails to resolve, and the address
    // looked up before it stays.
    let (host, port) = unsafe {
        let receiver = pg_sys::WalRcv;
        let host = CStr::from_ptr(std::ptr::addr_of!((*receiver).sender_host).cast());
        (host.to_string_lossy().into_owned(), (*receiver).sender_port)
    };
    let port = u16::try_from(port).ok()?;
    (!host.is_empty() && !host.starts_with('/')).then_some((host, port))
}

/// A standby that nobody is promoting. Stopping one during its promotion would only delay the failover.
fn following() -> bool {
    // SAFETY: both read shared memory that every server process is attached to.
    unsafe { pg_sys::RecoveryInProgress() && !pg_sys::PromoteIsTriggered() }
}

/// Stops the whole server at once. An immediate stop, because a fast one first writes out memory and the
/// server still counts as running meanwhile. A standby keeps all the WAL that it said it has.
fn stop_server() {
    extern "C" {
        fn kill(pid: std::ffi::c_int, signal: std::ffi::c_int) -> std::ffi::c_int;
    }
    // SAFETY: PostmasterPid is set in every child, and this worker ends before the postmaster does.
    if unsafe { kill(pg_sys::PostmasterPid, pg_sys::SIGQUIT as i32) } != 0 {
        let error = std::io::Error::last_os_error();
        warning!("pg_topics standby watcher: the server could not be stopped: {error}");
    }
}

#[no_mangle]
#[pg_guard]
pub extern "C-unwind" fn pg_topics_standby_main(_arg: pg_sys::Datum) {
    stop_on_sigterm();
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP);
    let limit = Duration::from_secs(u64::from(STANDBY_RESTART_AFTER.get().unsigned_abs()));
    let mut contact = Contact::default();
    let mut primary = Primary::default();
    while following() {
        let reached = primary.reached();
        if contact.returned(reached, Instant::now(), limit) && following() {
            log!(
                "pg_topics standby watcher: the primary answers again after {} s or more. Stopping this standby, so that it starts again and is checked before it can take over.",
                limit.as_secs()
            );
            stop_server();
        }
        wait_latch(TICK.as_millis() as i64);
    }
}

#[cfg(test)]
mod unit {
    use super::*;

    const LIMIT: Duration = Duration::from_secs(15);

    /// The seconds at which a standby that made these looks would stop.
    fn stops(looks: &[(u64, bool)]) -> Vec<u64> {
        let start = Instant::now();
        let mut contact = Contact::default();
        looks
            .iter()
            .filter(|(at, reached)| {
                contact.returned(*reached, start + Duration::from_secs(*at), LIMIT)
            })
            .map(|(at, _)| *at)
            .collect()
    }

    #[test]
    fn stops_at_the_first_contact_after_a_long_absence() {
        assert_eq!(
            stops(&[(0, true), (1, false), (15, true), (16, true)]),
            [15]
        );
    }

    #[test]
    fn a_short_absence_is_no_reason_to_stop() {
        assert!(stops(&[(0, true), (1, false), (14, true), (28, true)]).is_empty());
    }

    #[test]
    fn a_lost_primary_never_stops_the_standby() {
        assert!(stops(&[(0, true), (1, false), (60, false), (600, false)]).is_empty());
    }

    #[test]
    fn a_server_that_starts_without_its_primary_waits_for_it() {
        assert!(stops(&[(0, false), (60, false), (90, true)]).is_empty());
    }

    #[test]
    fn a_standby_that_was_itself_frozen_stops() {
        assert_eq!(stops(&[(0, true), (40, true)]), [40]);
    }
}
