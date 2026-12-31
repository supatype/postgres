//! One slot worker: a readiness-driven event loop over non-blocking sockets,
//! parsing RESP and dispatching against its own shared-memory partition. No
//! transaction is ever opened on this path; a command is a shmem read/write
//! plus, for logged tiers, a handoff to the commit batcher. This is the
//! hot path the latency benchmarks measure.
//!
//! Readiness comes from `mio` (epoll on Linux, kqueue on macOS); we still own
//! the sockets and shared memory ourselves via libc and only register the raw
//! fds with mio through `SourceFd`. mio is edge-triggered, which is safe here
//! because every fd is drained to `EAGAIN` on each wake (reads, writes, accept,
//! and the cross-worker wake fd).

/// The error redis gives for a malformed integer argument, which is most of
/// them. The commands that answer something else say so at their call site.
const ERR_NOT_INT: &str = "ERR value is not an integer or out of range";

/// Parse an integer argument strictly (#150) or refuse the command.
///
/// A macro rather than a function because the refusal is an early `return` from
/// the caller. Swapping the parser alone was not enough and that is the whole
/// trap in this change: nearly every one of these sites read
/// `...parse().ok().unwrap_or(0)`, so a rejected argument became a silent
/// DEFAULT rather than an error -- `LINDEX l +1` would have quietly answered
/// with element 0 instead of refusing.
macro_rules! int_arg {
    ($out:expr, $arg:expr) => {
        match resp::arg_int($arg) {
            Some(v) => v,
            None => {
                resp::error($out, ERR_NOT_INT);
                return;
            }
        }
    };
    // A command with its own error text for this argument.
    ($out:expr, $arg:expr, $msg:expr) => {
        match resp::arg_int($arg) {
            Some(v) => v,
            None => {
                resp::error($out, $msg);
                return;
            }
        }
    };
}

/// `int_arg!` for an argument that must also be non-negative.
macro_rules! uint_arg {
    ($out:expr, $arg:expr) => {
        match resp::arg_uint($arg) {
            Some(v) => v,
            None => {
                resp::error($out, ERR_NOT_INT);
                return;
            }
        }
    };
    ($out:expr, $arg:expr, $msg:expr) => {
        match resp::arg_uint($arg) {
            Some(v) => v,
            None => {
                resp::error($out, $msg);
                return;
            }
        }
    };
}

use crate::aggr;
use crate::arity;
use crate::batcher::{Batcher, Tier};
use crate::bitmap;
use crate::crc16;
use crate::durability::Policy;
use crate::expiry::{self, ExpireCond, ExpireOpt, Rule, StringCmd};
use crate::prob;
use crate::pubsub;
use crate::resp::{self, Limits, Parse};
use crate::ring;
use crate::share::{self, RingShare, TenantId, TenantRates};
use crate::store::{now_micros, Lookup, Store, KIND_HASH, KIND_LIST, KIND_SET, KIND_ZSET};
use mio::unix::SourceFd;
use mio::{Events, Interest, Poll, Registry, Token};
use std::collections::{HashMap, HashSet};
use std::io;
use std::io::{Read, Write};
use std::os::unix::io::RawFd;
use std::sync::Arc;
use std::time::{Duration, Instant};

const POLL_MAX: usize = 1024;
const READ_CHUNK: usize = 64 * 1024;

/// How much one connection may read off its socket before what it read is
/// parsed. The parser's limits only bound memory if the parser gets to run: a
/// client that sends as fast as this loop reads would otherwise keep it reading.
const READ_BUDGET: usize = 1 << 20;

/// A staged write: (key, value, expires_at_micros, kind). `kind` is the value's
/// type tag so aggregates persist and recover as the right type.
pub type PendingWrite = (Vec<u8>, Vec<u8>, i64, u8);

/// Sentinel `expires_at` marking a delete (tombstone) carried through the ring,
/// so the persistence worker removes the key from the backing table instead of
/// upserting it; otherwise a deleted key would resurrect on crash recovery.
pub const DELETE_TOMBSTONE: i64 = -1;

/// This worker's place in the slot->worker map, plus the address of every peer,
/// so a key it does not own can be answered with `MOVED <slot> <host>:<port>`,
/// and the whole map can be published through `CLUSTER SLOTS`/`SHARDS`/`NODES`.
struct Routing {
    index: usize,
    nworkers: usize,
    /// `host:port` of each slot worker, indexed by worker number.
    endpoints: Vec<String>,
    /// A stable 40-hex-char node id per worker. Cluster clients key their cached
    /// topology on these, so they are derived from the endpoint rather than
    /// randomised: a worker keeps its id across restarts.
    node_ids: Vec<String>,
}

impl Routing {
    fn host_port(&self, w: usize) -> (&str, u16) {
        let ep = self.endpoints.get(w).map(String::as_str).unwrap_or("");
        match ep.rsplit_once(':') {
            Some((h, p)) => (h, p.parse().unwrap_or(0)),
            None => (ep, 0),
        }
    }

    fn node_id(&self, w: usize) -> &str {
        self.node_ids.get(w).map(String::as_str).unwrap_or("")
    }
}

/// A deterministic 40-hex-char cluster node id for `endpoint`.
fn node_id_for(endpoint: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(endpoint.as_bytes());
    digest.iter().take(20).map(|b| format!("{b:02x}")).collect()
}


// ---- COMMAND introspection -----------------------------------------------
// Cluster clients that do not ship a static command table (redis-py, most
// notably) call `COMMAND` at connect and extract each command's key positions
// from the reply. Without it they can route nothing; the slot map alone is not
// enough. Positions here must agree with `key_indices`, which is what the server
// actually treats as keys.

/// `(first_key, last_key, step)` for one command shape.
struct CmdSpec {
    name: &'static str,
    write: bool,
    first: i64,
    last: i64,
    step: i64,
    /// Keys are located by a `numkeys` argument, so a client must ask
    /// `COMMAND GETKEYS` rather than read fixed positions.
    movable: bool,
}

/// Key at argument 1: the overwhelming majority of commands.
const CMD_KEY1_READ: &[&str] = &[
    "GET", "TTL", "PTTL", "TYPE", "STRLEN", "GETRANGE", "EXPIRETIME", "PEXPIRETIME",
    "GETBIT", "BITCOUNT", "BITPOS", "BITFIELD_RO",
    "HGET", "HMGET", "HGETALL", "HKEYS", "HVALS", "HLEN", "HEXISTS", "HSTRLEN", "HRANDFIELD",
    "LLEN", "LINDEX", "LRANGE", "LPOS",
    "ZSCORE", "ZMSCORE", "ZCARD", "ZRANK", "ZREVRANK", "ZRANGE", "ZREVRANGE",
    "ZRANGEBYSCORE", "ZREVRANGEBYSCORE", "ZCOUNT", "ZRANDMEMBER", "ZRANGEBYLEX",
    "ZREVRANGEBYLEX", "ZLEXCOUNT",
    "SCARD", "SISMEMBER", "SMISMEMBER", "SMEMBERS", "SRANDMEMBER",
    "HSCAN", "SSCAN", "ZSCAN",
    "BF.EXISTS", "BF.MEXISTS", "BF.INFO", "BF.CARD", "BF.SCANDUMP",
    "CF.EXISTS", "CF.MEXISTS", "CF.COUNT", "CF.INFO", "CF.SCANDUMP",
];
const CMD_KEY1_WRITE: &[&str] = &[
    "SET", "SETNX", "GETSET", "INCR", "DECR", "INCRBY", "DECRBY", "EXPIRE", "PEXPIRE",
    "EXPIREAT", "PEXPIREAT", "PERSIST", "APPEND", "GETDEL", "SETEX", "PSETEX", "GETEX",
    "SETRANGE", "INCRBYFLOAT",
    "SETBIT", "BITFIELD",
    "HSET", "HMSET", "HSETNX", "HDEL", "HINCRBY", "HINCRBYFLOAT",
    "LPUSH", "RPUSH", "LPUSHX", "RPUSHX", "LPOP", "RPOP", "LSET", "LTRIM", "LINSERT", "LREM",
    "ZADD", "ZREM", "ZINCRBY", "ZPOPMIN", "ZPOPMAX",
    "SADD", "SREM", "SPOP",
    "BF.RESERVE", "BF.ADD", "BF.MADD", "BF.INSERT", "BF.LOADCHUNK",
    "CF.RESERVE", "CF.ADD", "CF.ADDNX", "CF.INSERT", "CF.INSERTNX", "CF.DEL", "CF.LOADCHUNK",
];
/// Every argument is a key.
const CMD_ALLKEYS_READ: &[&str] = &["EXISTS", "MGET", "TOUCH", "SUNION", "SINTER", "SDIFF", "WATCH"];
const CMD_ALLKEYS_WRITE: &[&str] =
    &["DEL", "UNLINK", "SUNIONSTORE", "SINTERSTORE", "SDIFFSTORE"];
/// Source and destination key.
const CMD_TWOKEY_WRITE: &[&str] =
    &["RENAME", "RENAMENX", "COPY", "LMOVE", "RPOPLPUSH", "SMOVE", "ZRANGESTORE"];
/// `numkeys`-style: key count is an argument, so positions are not fixed.
const CMD_MOVABLE_READ: &[&str] = &["ZUNION", "ZINTER", "ZDIFF", "SINTERCARD"];
const CMD_MOVABLE_WRITE: &[&str] = &["ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE", "ZMPOP"];
/// Commands that take no keys; a cluster client may send these to any worker.
const CMD_KEYLESS: &[&str] = &[
    "PING", "ECHO", "INFO", "DBSIZE", "FLUSHALL", "FLUSHDB", "SCAN", "KEYS", "COMMAND",
    "CLUSTER", "HELLO", "AUTH", "CLIENT", "CONFIG", "SELECT", "RESET", "MEMORY", "DEBUG",
    "TIME", "MULTI", "EXEC", "DISCARD", "UNWATCH", "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE",
    "PUNSUBSCRIBE", "PUBLISH", "PUBSUB", "QUIT",
];

fn command_specs() -> Vec<CmdSpec> {
    let mut v = Vec::with_capacity(160);
    let mut add = |names: &[&'static str], write: bool, first: i64, last: i64, step: i64, movable: bool| {
        for name in names {
            v.push(CmdSpec { name, write, first, last, step, movable });
        }
    };
    add(CMD_KEY1_READ, false, 1, 1, 1, false);
    add(CMD_KEY1_WRITE, true, 1, 1, 1, false);
    add(CMD_ALLKEYS_READ, false, 1, -1, 1, false);
    add(CMD_ALLKEYS_WRITE, true, 1, -1, 1, false);
    add(&["MSET", "MSETNX"], true, 1, -1, 2, false);
    add(CMD_TWOKEY_WRITE, true, 1, 2, 1, false);
    add(CMD_MOVABLE_READ, false, 0, 0, 0, true);
    add(CMD_MOVABLE_WRITE, true, 0, 0, 0, true);
    add(&["OBJECT"], false, 2, 2, 1, false);
    // BITOP <op> dest src…: the operation name sits where a key usually does,
    // so the keys start at argument 2 and run to the end.
    add(&["BITOP"], true, 2, -1, 1, false);
    // Sharded pub/sub channels are routed by slot exactly as keys are, and
    // redis reports first_key = 1 for all three so a cluster client hashes the
    // channel name. They are NOT in `key_indices`, though: a channel is not a
    // key for ACL purposes (redis has a separate `&channel` permission class),
    // and running them through the keyspace ACL would silently give them
    // different permission semantics from SUBSCRIBE/PUBLISH.
    add(&["SSUBSCRIBE", "SUNSUBSCRIBE"], false, 1, -1, 1, false);
    add(&["SPUBLISH"], false, 1, 1, 1, false);
    add(CMD_KEYLESS, false, 0, 0, 0, false);
    v
}

/// One `COMMAND` reply entry: `[name, arity, flags, first, last, step]`.
fn write_command_entry(out: &mut Vec<u8>, c: &CmdSpec) {
    resp::array_header(out, 6);
    resp::bulk(out, c.name.to_ascii_lowercase().as_bytes());
    // Variadic minimum: every listed command takes at least its own name, and
    // keyed ones at least one key. Clients use this only as a lower bound.
    resp::integer(out, if c.first > 0 { -2 } else { -1 });
    let mut flags: Vec<&str> = vec![if c.write { "write" } else { "readonly" }];
    if c.movable {
        flags.push("movablekeys");
    }
    resp::array_header(out, flags.len());
    for f in flags {
        resp::simple(out, f);
    }
    resp::integer(out, c.first);
    resp::integer(out, c.last);
    resp::integer(out, c.step);
}

/// Enqueue one record into the ring sharded by key slot (same shard function as
/// the write path, so a key's writes and deletes always reach the same worker).
///
/// Backpressure: if the ring is full, wait (bounded) for the persistence worker
/// to drain rather than giving up immediately. Under sustained overload this
/// throttles the RESP write path to the drain rate. Past the deadline the push
/// fails and is counted (`ring_stats.dropped`); in a sync-ack tier the caller
/// turns that into a client-visible error rather than a `+OK`, so a failure
/// here is never silent data loss.
///
/// The wait is still inline on the event loop, so it stalls every connection on
/// this worker for up to `PUSH_DEADLINE`. That is why the deadline is short and
/// tunable; parking the connection and resuming it on drain, the way
/// `resolve_acks` defers replies, is the proper fix and is not done here.
pub const PUSH_DEADLINE: Duration = Duration::from_secs(2);

/// How many bytes of held reply a single connection may accumulate while its
/// durable writes are still committing.
///
/// A sync-ack tier holds a connection's replies until the records behind them
/// commit, so a pipelining client can queue replies faster than the persist
/// worker retires them. This caps that queue: past it the connection stops
/// being read until an ack resolves, which is the same backpressure that used
/// to apply at the very first outstanding write. At roughly five bytes per
/// `+OK` this is a deep pipeline, and for reads (where the bytes actually
/// are) it bounds memory rather than command count, which is the useful
/// thing to bound.
pub const MAX_HELD_REPLY_BYTES: usize = 1 << 20;

/// How much undelivered pub/sub may pile up for one subscriber before it is
/// disconnected. 0 disables the limit.
///
/// `MAX_HELD_REPLY_BYTES` above does not cover this. It bounds a client's own
/// pipelined replies, applied on the DISPATCH path -- so it can only fire for a
/// connection that is sending commands. A pure subscriber sends nothing: its
/// buffer is filled by OTHER clients' publishes, and nothing was checking it.
///
/// Measured before this existed, on a subscriber that subscribed and then never
/// read: publishing 256 MB to it took the worker's RSS from 708 MB to 961 MB,
/// linear in what was published, with the worker still answering PING. Nothing
/// stops that short of the OOM killer, and in an in-Postgres background worker
/// that takes the cluster with it.
///
/// 32 MiB matches redis's own default for the pubsub class
/// (`client-output-buffer-limit pubsub 33554432 8388608 60`). Redis also has a
/// soft limit -- 8 MiB sustained for 60s -- which is not implemented here: it
/// needs per-connection timing to catch a subscriber that is slow rather than
/// stopped, and the hard limit is what prevents the crash.
pub const DEFAULT_PUBSUB_BUFFER_BYTES: usize = 32 << 20;

/// How many commands one connection may be served in a single event-loop pass.
///
/// `process` used to drain a connection's whole read buffer before yielding, so
/// a client pipelining deeply was served to completion while every other
/// connection on the worker waited. Measured, that took an unrelated connection
/// from 91 586 operations in five seconds to one operation in eight. The budget
/// bounds the damage: past it the connection is marked backlogged and revisited
/// on the next pass, so service is interleaved rather than first-come.
///
/// Large enough that an ordinary pipelined batch still completes in one or two
/// passes, small enough that a flood cannot monopolise the loop.
pub const MAX_COMMANDS_PER_PASS: usize = 256;

/// How long the loop may sleep while a connection is parked on a full ring.
///
/// Short enough that the connection resumes promptly once the persist worker
/// frees space, long enough that waiting is a sleep rather than a spin. A zero
/// timeout here starves the very worker whose progress the park is waiting for.
pub const PARKED_RETRY_INTERVAL: Duration = Duration::from_millis(1);

/// Reply for a write the store could not hold. Redis uses this exact text when
/// memory pressure prevents a write, and clients special-case it, so reusing it
/// means an existing client library handles the condition it already knows.
/// `resp::DEFAULT_MAX_BULK_LEN` as an i32, for the GUC definition.
pub const DEFAULT_MAX_VALUE_BYTES: i32 = 512 * 1024 * 1024;

pub const OOM_ERR: &str = "OOM command not allowed when used memory > 'maxmemory'.";

/// Report a store write that did not happen, instead of replying success.
///
/// `Store::set`/`set_typed` return false when the value cannot be allocated:
/// larger than the arena, or the arena is full of entries that cannot be
/// evicted (a referenced value awaiting persistence, for instance). Every call
/// site used to discard that, so the client was told `+OK` for a value the very
/// next `GET` would not return.
#[must_use]
fn wrote(out: &mut Vec<u8>, ok: bool) -> bool {
    if !ok {
        resp::error(out, OOM_ERR);
    }
    ok
}

/// Values at or below this are copied into the ring; larger ones are staged by
/// reference (see [`ring::KIND_REF`]).
///
/// 8 KiB is the store's largest slab class, so this is exactly the line between
/// a value that fits a size class and one that takes the OVERSIZED path. Below
/// it the copy is a few microseconds and buys complete independence from
/// eviction, which is worth keeping for the overwhelming majority of traffic.
/// Above it the copy is both expensive and the thing that made ring capacity a
/// ceiling on value size, so those go by reference.
pub const INLINE_MAX: usize = 8 * 1024;

/// Which ring a key's records go to. A key always maps to the same shard, so
/// its writes and deletes stay ordered and cannot conflict on `ON CONFLICT`.
#[inline]
fn shard_of(n: usize, key: &[u8]) -> usize {
    if n <= 1 {
        0
    } else {
        crc16::key_slot(key) as usize % n
    }
}

/// Enqueue one record on the ring its key shards to, waiting out a full ring
/// for up to [`PUSH_DEADLINE`].
///
/// `who` is the tenant the record is charged to for the per-tenant share (#43);
/// 0 for an unscoped or exempt connection, which is not accounted. The charge
/// happens here rather than at the pre-flight because only a record that was
/// actually pushed occupies ring bytes, and only after the push is its end
/// position known.
/// `(ring, tenant, in-flight bytes, times held back)` for the tenants this
/// worker has ring accounting for (#43).
///
/// `only` restricts the answer to one tenant; 0 means every tenant. A scoped
/// connection is given only its own row, because the whole point of the
/// `{tenant}:` namespace is that one tenant cannot observe another; reporting
/// a neighbour's write volume through INFO would be a hole in exactly the
/// boundary this accounting exists to defend.
///
/// A free function rather than a method so callers can hold a mutable borrow of
/// another of the server's fields (the reply buffer) at the same time.
fn tenant_ring_usage(
    shares: &[RingShare],
    names: &HashMap<TenantId, String>,
    only: TenantId,
) -> Vec<(usize, String, u64, u64)> {
    let mut out = Vec::new();
    for (i, sh) in shares.iter().enumerate() {
        for (id, bytes, held) in sh.snapshot() {
            if only != 0 && id != only {
                continue;
            }
            let name = names
                .get(&id)
                .map(|n| sanitize_label(n))
                .unwrap_or_else(|| format!("x{id:016x}"));
            out.push((i, name, bytes, held));
        }
    }
    out.sort();
    out
}

/// Reduce a tenant name to something that cannot break a line-oriented reply.
/// Names come from the credential table, so they are not attacker-controlled,
/// but an INFO section whose framing depends on that is a framing bug waiting
/// for someone to create a tenant with a newline in it.
fn sanitize_label(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
        .collect()
}

fn shard_push(
    producers: &[ring::Producer],
    shares: &mut [RingShare],
    who: TenantId,
    key: &[u8],
    val: &[u8],
    exp: i64,
    kind: u8,
) -> Option<(usize, u64)> {
    let n = producers.len();
    if n == 0 {
        return None;
    }
    let shard = shard_of(n, key);
    let p = &producers[shard];
    let charge = |shares: &mut [RingShare]| {
        if let Some(sh) = shares.get_mut(shard) {
            sh.record(who, (ring::REC_HDR + key.len() + val.len()) as u64, p.tail());
        }
    };
    if let Some(seq) = p.push(key, val, exp, kind) {
        charge(shares);
        return Some((shard, seq));
    }
    let deadline = Instant::now() + PUSH_DEADLINE;
    loop {
        std::thread::sleep(Duration::from_micros(50));
        if let Some(seq) = p.push(key, val, exp, kind) {
            charge(shares);
            return Some((shard, seq));
        }
        if Instant::now() >= deadline {
            // Persistence is wedged or the value cannot be encoded. Count it
            // and let the caller decide: a sync-ack tier answers with an error.
            p.note_drop();
            return None;
        }
    }
}

// ---- security: RESP AUTH -> role, keyspace ACL, forced tenant scoping ----

/// A RESP credential: maps an AUTH username to a Postgres role + tenant.
///
/// `secret` is either a hashed verifier `sha256$<salt_hex>$<hash_hex>` (produced
/// by `supacache.set_credential`, the recommended path; the plaintext is never
/// stored) or, for local/legacy use, a bare plaintext string. `verify` accepts
/// both and always compares in constant time.
#[derive(Clone)]
pub struct Cred {
    pub secret: String,
    pub role: String,
    pub tenant: String,
}

/// Constant-time byte comparison: no early exit on the first mismatch, so it
/// leaks neither which byte differs nor (for equal lengths) how many match.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

impl Cred {
    /// True if `presented` matches this credential's secret.
    pub fn verify(&self, presented: &[u8]) -> bool {
        verify_secret(&self.secret, presented)
    }
}

/// True if `presented` matches a stored secret: a `sha256$<salt>$<hash>`
/// verifier, or a legacy plaintext secret (local/dev).
pub fn verify_secret(secret: &str, presented: &[u8]) -> bool {
    let Some(rest) = secret.strip_prefix("sha256$") else {
        // legacy plaintext (local/dev)
        return ct_eq(secret.as_bytes(), presented);
    };
    // sha256$<salt_hex>$<hash_hex>
    let mut parts = rest.splitn(2, '$');
    let (salt_hex, hash_hex) = match (parts.next(), parts.next()) {
        (Some(s), Some(h)) => (s, h),
        _ => return false,
    };
    let (salt, expected) = match (hex_decode(salt_hex), hex_decode(hash_hex)) {
        (Some(s), Some(h)) => (s, h),
        _ => return false,
    };
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(&salt);
    hasher.update(presented);
    let got = hasher.finalize();
    ct_eq(got.as_slice(), &expected)
}

/// One keyspace ACL rule: a role may read/write keys under `prefix`.
#[derive(Clone)]
pub struct AclRule {
    pub prefix: Vec<u8>,
    pub can_read: bool,
    pub can_write: bool,
}

/// The full auth configuration, loaded from SQL by the extension and handed to
/// the worker. When present, RESP AUTH is required for keyed commands; when
/// absent, the worker runs in local/no-auth mode (matches local dev).
pub struct AuthConfig {
    pub creds: HashMap<String, Cred>,
    pub acl: HashMap<String, Vec<AclRule>>,
    pub exempt: HashSet<String>, // roles that bypass ACL + scoping
}

/// The RESP user `pg_keyspace.password_file` sets the password of.
pub const FILE_CRED_USER: &str = "supatype";
/// The role that user acts as: exempt (`supatype_mask.exempt_roles`), so it
/// sees the raw keyspace and needs no ACL rows. Its tenant is empty.
pub const FILE_CRED_ROLE: &str = "service_role";

/// The password a `pg_keyspace.password_file` holds: its contents less one
/// trailing newline (`\n` or `\r\n`), which is what an editor or `echo` leaves.
/// Nothing else is trimmed, because spaces can be part of a password. A file
/// with nothing but whitespace in it is an error, not an empty password: read
/// as no password, it would leave the keyspace open to every client.
pub fn password_from_file(bytes: &[u8]) -> Result<String, String> {
    let body = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    let body = body.strip_suffix(b"\r").unwrap_or(body);
    let text = std::str::from_utf8(body).map_err(|_| "is not UTF-8 text".to_string())?;
    if text.trim().is_empty() {
        return Err("holds no password".into());
    }
    Ok(text.to_string())
}

/// The auth config a worker serves with when `pg_keyspace.password_file` is
/// set: the credentials from the table, with `supatype` taken from the file
/// alone. `password` is None when the file could not be used, and then
/// `supatype` has no password at all rather than whatever the table last held,
/// so a broken file closes that login instead of keeping an old one open.
///
/// Each worker builds this from the file itself, so a password the file holds
/// works on every worker at once, whichever of them writes the table.
pub fn with_file_credential(
    cfg: Option<AuthConfig>,
    exempt: HashSet<String>,
    password: Option<&str>,
) -> Option<AuthConfig> {
    let mut cfg = cfg.unwrap_or(AuthConfig { creds: HashMap::new(), acl: HashMap::new(), exempt });
    cfg.creds.remove(FILE_CRED_USER);
    if let Some(pw) = password {
        let cred = Cred { secret: pw.to_string(), role: FILE_CRED_ROLE.into(), tenant: String::new() };
        cfg.creds.insert(FILE_CRED_USER.into(), cred);
    }
    (!cfg.creds.is_empty()).then_some(cfg)
}

/// A live config swap applied by `run_with` (SIGHUP hot-reload). Each field is
/// `Some(new)` to change it or `None` to leave it as-is; the inner `Option` is
/// the value itself (e.g. `Some(None)` clears auth -> no-auth mode).
#[derive(Default)]
pub struct Reload {
    pub auth: Option<Option<AuthConfig>>,
    pub tls: Option<Option<Arc<rustls::ServerConfig>>>,
    /// `pg_keyspace.require_auth`, which is a SIGHUP setting like the
    /// credentials it guards.
    pub require_auth: Option<bool>,
}

/// Per-iteration control returned by the `run_with` tick closure.
pub enum Tick {
    /// Keep running.
    Continue,
    /// Stop the event loop (e.g. SIGTERM).
    Stop,
    /// Hot-reload credentials and/or the TLS cert on SIGHUP. New TLS only affects
    /// connections accepted after the swap; existing sessions keep their session.
    Reload(Reload),
}

enum Deny {
    Perm,
    Nil,
}

const NOAUTH: &str = "NOAUTH Authentication required.";
const WRONGPASS: &str = "WRONGPASS invalid username-password pair or user is disabled.";
/// Redis's refusal of a HELLO that neither follows a login nor carries one.
const HELLO_NOAUTH: &str = "NOAUTH HELLO must be called with the client already authenticated, \
     otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the \
     client and select the RESP protocol version at the same time";

/// The commands Redis flags `no-auth`: the ways to log in (AUTH, HELLO with
/// its inline AUTH) and the ways out (QUIT, RESET). Everything else waits for
/// a login when auth is in force.
fn runs_before_auth(cmd: &[u8]) -> bool {
    matches!(cmd, b"AUTH" | b"HELLO" | b"QUIT" | b"RESET")
}

/// Redis's rule for a client name and `CLIENT SETINFO` values: printable ASCII
/// without space, so each stays one field in `CLIENT LIST`.
fn one_client_field(value: &[u8]) -> bool {
    value.iter().all(|b| (b'!'..=b'~').contains(b))
}

/// The user a connection is before it logs in, as in Redis.
const DEFAULT_USER: &str = "default";

/// Room for one `CLIENT LIST` line, so a reply's buffer is sized once.
const CLIENT_LINE_BYTES: usize = 256;

/// `CLIENT ID`s carry the slot worker's index above this bit, so two workers,
/// which are separate processes with their own counters, never hand out the
/// same id: 2^40 connections per worker before a sequence could reach it.
const CLIENT_ID_WORKER_SHIFT: u32 = 40;

/// What a login resolved to: the role and tenant the connection takes on.
struct Login {
    user: String,
    role: String,
    tenant: String,
    exempt: bool,
}

/// `SELECT <db>`: there is one database, 0, and anything else is out of range,
/// in Redis's words, rather than an OK that switched nothing.
fn select_reply(out: &mut Vec<u8>, db: &[u8]) {
    match resp::arg_int(db) {
        Some(0) => resp::simple(out, "OK"),
        Some(_) => resp::error(out, "ERR DB index is out of range"),
        None => resp::error(out, "ERR value is not an integer or out of range"),
    }
}

/// The parameters `CONFIG GET` can answer truthfully. Everything else about
/// this server is a `pg_keyspace.*` setting in postgresql.conf, so a pattern
/// that matches none of these gets Redis's empty reply, not a guess.
const CONFIG_KNOWN: &[(&str, &str)] = &[("databases", "1")];

/// `CONFIG GET <pattern> ...`; SET, RESETSTAT and REWRITE are refused.
fn config_reply(out: &mut Vec<u8>, args: &[Vec<u8>], resp3: bool) {
    let sub = args[1].to_ascii_uppercase();
    match sub.as_slice() {
        b"GET" => {
            let pats: Vec<Vec<u8>> = args[2..].iter().map(|p| p.to_ascii_lowercase()).collect();
            let hits: Vec<&(&str, &str)> = CONFIG_KNOWN
                .iter()
                .filter(|(k, _)| pats.iter().any(|p| glob_match(p, k.as_bytes())))
                .collect();
            resp::map_header(out, hits.len(), resp3);
            for (k, v) in hits {
                resp::bulk(out, k.as_bytes());
                resp::bulk(out, v.as_bytes());
            }
        }
        b"SET" | b"RESETSTAT" | b"REWRITE" => resp::error(
            out,
            &format!(
                "ERR CONFIG {} is not supported: pg_keyspace is configured by its \
                 pg_keyspace.* settings in postgresql.conf",
                String::from_utf8_lossy(&sub)
            ),
        ),
        _ => resp::error(out, &unknown_subcommand("CONFIG", &args[1])),
    }
}

/// Redis's reply to a subcommand it does not have, naming it as it was typed.
fn unknown_subcommand(cmd: &str, sub: &[u8]) -> String {
    format!("ERR unknown subcommand '{}'. Try {cmd} HELP.", String::from_utf8_lossy(sub))
}

/// `ip:port` of a connection's peer (`peer`) or of its local end, for
/// `CLIENT LIST`. Empty when the socket cannot say, rather than a made-up one.
fn sock_addr(fd: RawFd, peer: bool) -> String {
    let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
    let p = &mut sa as *mut _ as *mut libc::sockaddr;
    let rc = unsafe {
        if peer {
            libc::getpeername(fd, p, &mut len)
        } else {
            libc::getsockname(fd, p, &mut len)
        }
    };
    if rc != 0 || i32::from(sa.sin_family) != libc::AF_INET {
        return String::new();
    }
    let ip = std::net::Ipv4Addr::from(u32::from_be(sa.sin_addr.s_addr));
    format!("{ip}:{}", u16::from_be(sa.sin_port))
}

/// Which connections a `CLIENT LIST` shows.
enum ListFilter {
    All,
    Ids(Vec<u64>),
    /// TYPE normal (`false`) or pubsub (`true`).
    Pubsub(bool),
    /// TYPE master or replica: this server has neither.
    Nothing,
}

impl ListFilter {
    fn matches(&self, c: &Conn) -> bool {
        match self {
            ListFilter::All => true,
            ListFilter::Ids(ids) => ids.contains(&c.id),
            ListFilter::Pubsub(want) => c.subscribed() == *want,
            ListFilter::Nothing => false,
        }
    }
}

/// The filter of `CLIENT LIST [TYPE t] [ID id ...]`, or Redis's error for it.
fn client_list_filter(args: &[Vec<u8>]) -> Result<ListFilter, String> {
    let Some(first) = args.first() else { return Ok(ListFilter::All) };
    match first.to_ascii_uppercase().as_slice() {
        b"TYPE" if args.len() == 2 => match args[1].to_ascii_uppercase().as_slice() {
            b"NORMAL" => Ok(ListFilter::Pubsub(false)),
            b"PUBSUB" => Ok(ListFilter::Pubsub(true)),
            b"MASTER" | b"REPLICA" | b"SLAVE" => Ok(ListFilter::Nothing),
            _ => Err(format!("ERR Unknown client type '{}'", String::from_utf8_lossy(&args[1]))),
        },
        b"ID" if args.len() >= 2 => args[1..]
            .iter()
            .map(|a| resp::arg_int(a).filter(|&n| n > 0).map(|n| n as u64))
            .collect::<Option<Vec<u64>>>()
            .map(ListFilter::Ids)
            .ok_or_else(|| "ERR Invalid client ID".to_string()),
        _ => Err("ERR syntax error".into()),
    }
}

/// The filters of one `CLIENT KILL`, all of which a connection must match.
struct KillFilter {
    id: Option<u64>,
    user: Option<String>,
    /// Leave the calling connection alone (Redis's default, `SKIPME yes`).
    skipme: bool,
}

impl KillFilter {
    fn matches(&self, is_caller: bool, c: &Conn) -> bool {
        !(self.skipme && is_caller)
            && self.id.map_or(true, |id| c.id == id)
            && self.user.as_ref().map_or(true, |u| c.user_name() == u)
    }
}

enum LoginCheck {
    /// No auth in force: AUTH is accepted and changes nothing.
    Open,
    Granted(Login),
    Refused,
}

/// Per-connection CLIENT TRACKING state (server-assisted client-side caching).
/// `on` is the master switch; the rest select the flavour negotiated by
/// `CLIENT TRACKING ON [REDIRECT id] [PREFIX p ...] [BCAST] [OPTIN|OPTOUT]`.
#[derive(Default)]
struct Tracking {
    /// Tracking enabled on this connection.
    on: bool,
    /// Broadcasting mode: invalidations are driven by `prefixes` at write time
    /// rather than by recording each read. With no prefixes, the whole keyspace.
    bcast: bool,
    /// Scoped key prefixes to broadcast on (BCAST). Empty => match every key.
    prefixes: Vec<Vec<u8>>,
    /// OPTIN: cache only reads that follow `CLIENT CACHING YES`.
    optin: bool,
    /// OPTOUT: cache every read except those following `CLIENT CACHING NO`.
    optout: bool,
    /// One-shot `CLIENT CACHING` flag consumed by the next command: `Some(true)`
    /// opts the next read in, `Some(false)` opts it out.
    caching: Option<bool>,
    /// REDIRECT target's `CLIENT ID`, looked up at each delivery so a target
    /// that has closed is gone for good, even once its fd is reused; 0 delivers
    /// to this connection itself.
    /// A RESP2 connection may only track when it redirects to another client.
    redirect: u64,
}

impl Tracking {
    /// The REDIRECT target as `CLIENT GETREDIR` and `CLIENT LIST` show it:
    /// -1 while tracking is off.
    fn redir(&self) -> i64 {
        if self.on { self.redirect as i64 } else { -1 }
    }
}

struct Conn {
    rbuf: Vec<u8>,
    wbuf: Vec<u8>,
    wpos: usize,
    want_write: bool,
    closing: bool,
    /// The client shut down its sending side: what it already sent is
    /// answered, and then the connection closes (R2-FF1).
    peer_closed: bool,
    // auth state (only meaningful when the worker has an AuthConfig)
    authed: bool,
    role: String,
    tenant: String,
    // The tenant's identity for per-tenant ring accounting (#43), computed once
    // at AUTH so the write path is a field read. 0 means "not scoped":
    // unauthenticated, or an exempt service role, both of which are unpoliced.
    tenant_id: share::TenantId,
    exempt: bool,
    // durable sync-ack: the highest (ring, seq) per ring that this connection's
    // held replies are waiting on. While non-empty nothing is flushed, so every
    // reply behind it stays behind it and command order is preserved by `wbuf`
    // alone. Commands ARE still read and applied meanwhile, up to
    // `MAX_HELD_REPLY_BYTES` of held reply. That is what lets a pipelined
    // client put more than one write into a single persist window.
    //
    // One entry per ring, holding the highest sequence seen, because a ring
    // commits in order: waiting for the newest record on a ring implies every
    // earlier one on it has committed too.
    ack: Vec<(usize, u64)>,
    // Backpressure park: the persistence ring had no room for this command's
    // record, so the command was NOT applied and NOT consumed from `rbuf`. It
    // is retried verbatim once the ring drains. Nothing is mutated and nothing
    // is replied while this is set, which is what keeps the shared-memory
    // store and `supacache.kv` from diverging under overload.
    parked: bool,
    // Served up to MAX_COMMANDS_PER_PASS this pass and still has complete
    // commands buffered. Revisited next pass rather than being drained now, so
    // one busy connection cannot starve the others.
    backlogged: bool,
    // The socket may still hold bytes: the last read stopped at READ_BUDGET, or
    // was not made because commands already in `rbuf` have yet to run. The poller
    // is edge-triggered and will not report them again, so the loop comes back
    // by itself. Leaving them in the socket is what bounds `rbuf`: TCP then slows
    // the client down.
    unread: bool,
    // When set, this connection is TLS: ciphertext on the socket, plaintext in
    // rbuf/wbuf. `wpos` then counts wbuf bytes already fed to the TLS writer.
    tls: Option<Box<rustls::ServerConnection>>,
    // pub/sub: channels and glob patterns this connection is subscribed
    // to. Non-empty => the connection is in RESP2 subscribe mode.
    subs: HashSet<Vec<u8>>,
    psubs: HashSet<Vec<u8>>,
    /// Sharded-pub/sub channels (`SSUBSCRIBE`). A separate namespace from
    /// `subs`, not a subset of it: `PUBLISH` never reaches these and `SPUBLISH`
    /// never reaches `subs`, and their subscription counters are independent.
    ssubs: HashSet<Vec<u8>>,
    // transactions: inside MULTI, commands are queued (raw argv) rather than run,
    // then executed atomically on EXEC. `watch` snapshots (scoped key, version)
    // at WATCH time; EXEC aborts (null array) if any snapshot no longer matches.
    in_multi: bool,
    /// A command was refused while queueing (an arity error), so EXEC must
    /// discard the transaction with EXECABORT, as Valkey does.
    multi_failed: bool,
    queued: Vec<Vec<Vec<u8>>>,
    watch: Vec<(Vec<u8>, Option<u64>)>,
    // RESP3 (set by `HELLO 3`): reply nulls/maps/sets/doubles use the RESP3 wire
    // forms and pub/sub + invalidations are delivered as push (`>`) frames.
    resp3: bool,
    // Server-assisted client-side caching (CLIENT TRACKING). Keys this
    // connection reads are recorded in the worker's `tracked` table (default /
    // OPTIN / OPTOUT modes) or matched by prefix at write time (BCAST); an
    // `invalidate` push is then sent to this connection or its REDIRECT target.
    track: Tracking,
    /// `CLIENT SETNAME`. Empty means unset, which `CLIENT GETNAME` answers with
    /// a null rather than an empty string -- the two are different replies and
    /// clients that label their connections read the difference.
    name: Vec<u8>,
    /// `CLIENT ID`. Never reused, unlike the fd it used to be: a connection
    /// opened after another closed was handed the same id, so `CLIENT KILL ID`
    /// or `TRACKING REDIRECT` could reach the wrong client.
    id: u64,
    /// The RESP user this connection logged in as. None is `default`, which
    /// every connection is until it logs in, as in Redis; kept as None so an
    /// accept or a RESET allocates nothing. What `CLIENT KILL USER` matches.
    user: Option<String>,
    /// When the connection was accepted, for `age=` in `CLIENT LIST`.
    since: Instant,
    /// `CLIENT SETINFO LIB-NAME` / `LIB-VER`, shown back by `CLIENT LIST`.
    lib_name: Vec<u8>,
    lib_ver: Vec<u8>,
}

impl Conn {
    /// The RESP user this connection is, `default` until it logs in.
    fn user_name(&self) -> &str {
        self.user.as_deref().unwrap_or(DEFAULT_USER)
    }

    /// Subscribed to any channel, pattern or shard channel: RESP2 subscribe
    /// mode, and `TYPE pubsub` in `CLIENT LIST`.
    fn subscribed(&self) -> bool {
        !self.subs.is_empty() || !self.psubs.is_empty() || !self.ssubs.is_empty()
    }

    /// Bytes already written into this connection's reply buffer but not yet
    /// sent. While a durable ack is outstanding `flush` holds all of it, so this
    /// is how far ahead of its commits a pipelining client has been allowed to
    /// run.
    fn held_reply_bytes(&self) -> usize {
        self.wbuf.len().saturating_sub(self.wpos)
    }

    /// Too much unsent reply to serve this connection any further for now.
    fn replies_full(&self) -> bool {
        self.held_reply_bytes() >= MAX_HELD_REPLY_BYTES
    }

    /// Commands already in `rbuf` are waiting to run, so nothing more is read.
    fn has_waiting_commands(&self) -> bool {
        self.backlogged || self.parked || self.replies_full()
    }

    /// Has work that no poll event will announce, and that can progress now.
    fn runnable(&self) -> bool {
        (self.backlogged || self.unread) && !self.parked && !self.closing && !self.replies_full()
    }

    /// Leave MULTI however it ends (EXEC, DISCARD, RESET or an abort): nothing
    /// queued, nothing watched, and no refusal carried into the next one.
    fn end_transaction(&mut self) {
        self.in_multi = false;
        self.multi_failed = false;
        self.queued.clear();
        self.watch.clear();
    }
}

pub struct Worker {
    store: Arc<Store>,
    batcher: Option<Arc<Batcher>>,
    tier: Tier,
    listen_fd: RawFd,
    // Readiness poller (epoll/kqueue). `registry` is a clone of `poll`'s registry
    // so fds can be (re)registered without borrowing `poll` while it is being
    // polled. Each fd registers under `Token(fd)`, so an event's token is the fd.
    poll: Poll,
    registry: Registry,
    conns: HashMap<RawFd, Conn>,
    args: Vec<(usize, usize)>,
    // when non-empty, every write is enqueued into one of these shared-memory
    // rings (sharded by key slot) and a dedicated persistence worker drains each,
    // so the RESP path never touches SPI. Multiple rings scale durable writes.
    producers: Vec<ring::Producer>,
    // Per-tenant in-flight accounting, one per ring (#43). Producer-local: the
    // event loop is the only producer, so no shared state and no atomics are
    // needed to keep it exact. Empty when persistence is off.
    shares: Vec<RingShare>,
    // Whether the per-tenant share is enforced (#43). On by default: it is
    // inert without tenant scoping and inert below half a ring, so the cost of
    // leaving it on is nothing until there is contention to resolve. The escape
    // hatch exists because a fairness policy that cannot be turned off is one an
    // operator cannot measure against.
    tenant_share: bool,
    // Per-tenant command rate (#43). Off unless configured; an over-rate tenant
    // parks and retries, exactly as one meeting a full ring does.
    rates: TenantRates,
    // Tenant scope names by id, for the stats surface only -- the accounting
    // itself is by id. Populated at AUTH, so it holds the tenants this worker
    // has actually seen rather than every configured one.
    tenant_names: HashMap<TenantId, String>,
    // Per-key durability (#164). `None` is the instance-wide behaviour every
    // deployment had before overrides existed: if the rings are attached, every
    // write goes through them. `Some` resolves each key to its own tier, so one
    // instance can carry a durable prefix beside an ephemeral cache.
    durability: Option<Policy>,
    // when set, RESP AUTH is required and keys are ACL-checked + tenant-scoped.
    auth: Option<AuthConfig>,
    // `pg_keyspace.require_auth`: AUTH is required even with no credential
    // loaded, so a server that has none yet refuses everything rather than
    // serving everyone.
    require_auth: bool,
    // durable tier: hold each write's RESP reply until its ring record commits.
    sync_ack: bool,
    // Cluster routing. When set, this worker serves only the keys whose CRC16
    // slot it owns and answers anything else with a Redis-Cluster `MOVED`
    // redirect. Enabled for persisted multi-worker deployments, where a write
    // taken by the wrong worker would be recovered into the owning worker's
    // segment after a restart and so silently vanish from the one that took it.
    routing: Option<Routing>,
    // Largest bulk string accepted from a client, from
    // `pg_keyspace.max_value_bytes`. The arena is the real bound on what
    // can be stored; this bounds what will even be buffered, so a hostile
    // client cannot make the server hold an arbitrary amount for a value
    // that is going to be refused anyway.
    max_value_bytes: usize,
    // TLS: when set, every accepted connection is wrapped in a TLS session so
    // the RESP wire is encrypted (the AUTH password is otherwise sent in clear).
    tls_config: Option<Arc<rustls::ServerConfig>>,
    // pub/sub: reverse indexes channel/pattern -> subscriber fds, so a
    // PUBLISH fans out without scanning every connection. Local to this worker.
    /// Per-subscriber cap on undelivered pub/sub (see
    /// `DEFAULT_PUBSUB_BUFFER_BYTES`). 0 disables it.
    pubsub_buf_limit: usize,
    channels: HashMap<Vec<u8>, HashSet<RawFd>>,
    patterns: HashMap<Vec<u8>, HashSet<RawFd>>,
    /// Sharded channels held on THIS worker, which is all of them for any
    /// channel this worker owns: a shard channel hashes to a slot like a key,
    /// and a client that subscribes anywhere else is redirected here. So unlike
    /// `channels` this needs no cross-worker routing table, and `SPUBLISH` does
    /// no shared-memory work at all -- which is the whole point of sharded
    /// pub/sub, and why Redis 7 added it.
    shard_channels: HashMap<Vec<u8>, HashSet<RawFd>>,
    // cross-worker pub/sub: when workers share a process (the scale-out
    // daemon), a shared Bus routes a PUBLISH to subscribers on *other* workers.
    // `None` for the single-worker in-PG extension (local delivery only).
    bus: Option<Arc<pubsub::Bus>>,
    worker_id: usize,
    // Server-assisted client-side caching: scoped key -> the fds that read it
    // while CLIENT TRACKING was on. A write to a key sends each of those fds an
    // `invalidate` push and drops the entry (the client re-reads to re-track).
    // Local to this worker, correct because each worker owns an independent
    // keyspace segment (daemon and in-PG extension alike): a key is only ever
    // read and written on the one worker that owns it, so no invalidation ever
    // needs to cross workers.
    tracked: HashMap<Vec<u8>, HashSet<RawFd>>,
    // Connections in BCAST tracking mode. A write checks each against its
    // prefixes instead of the per-read `tracked` table. Kept as a set so the
    // write path pays nothing when no connection is broadcasting.
    bcast_subs: HashSet<RawFd>,
    // The last `CLIENT ID` handed out by this worker; see `next_client_id`.
    client_seq: u64,
    // `CLIENT ID` -> fd for every live connection, kept in step at accept and
    // close, so finding a connection by id is not a scan of every connection.
    client_fds: HashMap<u64, RawFd>,
}

impl Worker {
    pub fn new(
        store: Arc<Store>,
        batcher: Option<Arc<Batcher>>,
        tier: Tier,
        addr: &str,
        port: u16,
    ) -> io::Result<Worker> {
        let listen_fd = listen(addr, port)?;
        let poll = Poll::new()?;
        let registry = poll.registry().try_clone()?;
        registry.register(
            &mut SourceFd(&listen_fd),
            Token(listen_fd as usize),
            Interest::READABLE,
        )?;
        Ok(Worker {
            store,
            batcher,
            tier,
            listen_fd,
            poll,
            registry,
            conns: HashMap::new(),
            args: Vec::with_capacity(8),
            producers: Vec::new(),
            shares: Vec::new(),
            tenant_share: true,
            rates: TenantRates::new(),
            tenant_names: HashMap::new(),
            durability: None,
            auth: None,
            require_auth: false,
            sync_ack: false,
            routing: None,
            max_value_bytes: resp::DEFAULT_MAX_BULK_LEN,
            tls_config: None,
            pubsub_buf_limit: DEFAULT_PUBSUB_BUFFER_BYTES,
            channels: HashMap::new(),
            patterns: HashMap::new(),
            shard_channels: HashMap::new(),
            bus: None,
            worker_id: 0,
            tracked: HashMap::new(),
            bcast_subs: HashSet::new(),
            client_seq: 0,
            client_fds: HashMap::new(),
        })
    }

    /// Join a cross-worker pub/sub Bus as the worker `set_worker_index` named
    /// (call that first). The Bus's wake fd is registered with this worker's
    /// poller so remote deliveries wake it promptly. The multi-worker daemon and
    /// the extension's slot workers both use it.
    pub fn set_bus(&mut self, bus: Arc<pubsub::Bus>) {
        let wfd = bus.wake_fd(self.worker_id);
        let _ = self
            .registry
            .register(&mut SourceFd(&wfd), Token(wfd as usize), Interest::READABLE);
        self.bus = Some(bus);
    }

    /// Durable tier: hold each write's reply until its ring record has committed.
    ///
    /// Instance-wide, and a ceiling rather than the whole answer once a
    /// durability policy is set: a key the policy puts at `relaxed` is acked
    /// immediately even here, but no key is held when this is off.
    pub fn set_sync_ack(&mut self, on: bool) {
        self.sync_ack = on;
    }

    /// Resolve each key's durability tier individually (#164).
    ///
    /// The policy narrows what the rings carry; it cannot widen it. The rings,
    /// the persistence workers and `set_sync_ack` are provisioned from the
    /// strongest tier the policy can produce, so an instance whose default tier
    /// is `ephemeral` still has rings when a prefix asks for `durable`.
    pub fn set_durability_policy(&mut self, policy: Policy) {
        self.durability = Some(policy);
    }

    /// Whether the policy stages `key` at all. Callers have already
    /// established that the rings exist.
    ///
    /// Takes the field rather than `&self` on purpose: the call sites run under
    /// a live `&mut self.conns` borrow (the reply buffer), and only a borrow of
    /// the individual field is disjoint from it.
    #[inline]
    fn policy_persists(durability: &Option<Policy>, key: &[u8]) -> bool {
        durability.as_ref().map_or(true, |p| p.persists(key))
    }

    /// Whether a write to `key` holds its RESP reply until the record commits.
    /// Same borrow reasoning as `policy_persists`.
    #[inline]
    fn holds_reply(durability: &Option<Policy>, sync_ack: bool, key: &[u8]) -> bool {
        sync_ack && durability.as_ref().map_or(true, |p| p.holds_reply(key))
    }

    /// Whether this command could stage anything at all, checked once before
    /// the store is touched so the common all-ephemeral write does no staging
    /// work -- `stages.push` clones the key and the value, which is not
    /// something to do and throw away on the hot path.
    ///
    /// Keyless writes (FLUSHDB) answer yes and filter per victim at their own
    /// site, because there is no key here to ask about.
    fn command_persists(&self, key_idxs: &[usize], args: &[Vec<u8>]) -> bool {
        if self.producers.is_empty() {
            return false;
        }
        let pol = match &self.durability {
            Some(p) => p,
            None => return true,
        };
        if key_idxs.is_empty() {
            return true;
        }
        key_idxs.iter().any(|&i| args.get(i).is_some_and(|k| pol.persists(k)))
    }

    /// Largest bulk string to accept from a client (`pg_keyspace.max_value_bytes`).
    pub fn set_max_value_bytes(&mut self, n: usize) {
        self.max_value_bytes = n.max(1);
    }

    /// Enable TLS: every accepted connection is wrapped in a server-side TLS
    /// session, so the RESP wire (including the AUTH password) is encrypted.
    pub fn set_tls_config(&mut self, cfg: Arc<rustls::ServerConfig>) {
        self.tls_config = Some(cfg);
    }

    /// Enable persistence: writes are sharded by key slot across these rings,
    /// each drained by its own persistence worker.
    pub fn set_ring_producers(&mut self, producers: Vec<ring::Producer>) {
        self.shares = (0..producers.len()).map(|_| RingShare::new()).collect();
        self.producers = producers;
    }

    /// Enforce (or stop enforcing) the per-tenant ring share.
    pub fn set_tenant_ring_share(&mut self, on: bool) {
        self.tenant_share = on;
    }

    /// Commands per second per tenant; 0 disables.
    pub fn set_tenant_rate_limit(&mut self, ops: u32) {
        self.rates.set_limit(ops);
    }

    /// `(ring, tenant, in-flight bytes, times held back)` for every tenant with
    /// ring activity on this worker (#43).
    pub fn tenant_ring_usage(&self) -> Vec<(usize, String, u64, u64)> {
        tenant_ring_usage(&self.shares, &self.tenant_names, 0)
    }

    /// Serve only this worker's slot range, redirecting every other key with a
    /// Redis-Cluster `MOVED`.
    ///
    /// `endpoints[w]` is the `host:port` a client should retry against for a key
    /// worker `w` owns. Persisted multi-worker deployments must enable this:
    /// recovery restores each key into the segment its slot range covers, so a
    /// worker that accepted a key it does not own would lose that key on the next
    /// restart, after having acked the write as durable.
    /// Cap undelivered pub/sub per subscriber; 0 disables it.
    pub fn set_pubsub_buf_limit(&mut self, bytes: usize) {
        self.pubsub_buf_limit = bytes;
    }

    pub fn set_slot_routing(&mut self, index: usize, nworkers: usize, endpoints: Vec<String>) {
        self.routing = if nworkers > 1 {
            let node_ids = endpoints.iter().map(|e| node_id_for(e)).collect();
            Some(Routing { index, nworkers, endpoints, node_ids })
        } else {
            None
        };
    }

    /// Enable access control: RESP AUTH required, keyspace ACL + tenant scope.
    pub fn set_auth_config(&mut self, auth: AuthConfig) {
        self.auth = Some(auth);
    }

    /// Which slot worker this is. Sets the high bits of every `CLIENT ID` it
    /// hands out, and its index on the cross-worker Bus (`set_bus`).
    pub fn set_worker_index(&mut self, w: usize) {
        self.worker_id = w;
    }

    /// A `CLIENT ID` no other connection to any worker has had: the worker's
    /// index above a per-worker sequence that only ever counts up.
    fn next_client_id(&mut self) -> u64 {
        self.client_seq += 1;
        ((self.worker_id as u64) << CLIENT_ID_WORKER_SHIFT) | self.client_seq
    }

    /// The live connection with this `CLIENT ID`.
    fn fd_of_client(&self, id: u64) -> Option<RawFd> {
        self.client_fds.get(&id).copied()
    }

    /// Require AUTH even when no credential is loaded (`pg_keyspace.require_auth`).
    pub fn set_require_auth(&mut self, on: bool) {
        self.require_auth = on;
    }

    pub fn run(&mut self) -> io::Result<()> {
        self.run_with(|| Tick::Continue, -1)
    }

    /// Run the event loop, calling `tick()` once per iteration (and whenever a
    /// signal interrupts the wait). `timeout_ms` bounds each poll so the
    /// tick runs even when idle (a Postgres background worker uses this to notice
    /// SIGTERM/SIGHUP). `Tick::Stop` ends the loop; `Tick::Reload(cfg)` swaps the
    /// auth config live. It is the hot-reload hook the extension drives on SIGHUP, so
    /// credential changes need no restart (`None` = switch to no-auth).
    pub fn run_with<F: FnMut() -> Tick>(&mut self, mut tick: F, timeout_ms: i32) -> io::Result<()> {
        let mut events = Events::with_capacity(POLL_MAX);
        // `timeout_ms < 0` means block indefinitely (matches the old epoll_wait -1).
        let timeout = if timeout_ms < 0 {
            None
        } else {
            Some(Duration::from_millis(timeout_ms as u64))
        };
        loop {
            match tick() {
                Tick::Stop => return Ok(()),
                Tick::Reload(r) => {
                    if let Some(a) = r.auth {
                        self.auth = a;
                    }
                    if let Some(t) = r.tls {
                        self.tls_config = t;
                    }
                    if let Some(on) = r.require_auth {
                        self.require_auth = on;
                    }
                }
                Tick::Continue => {}
            }
            // Work that no readability event will announce must not wait on the
            // poll at all; a park, which waits on the persist worker rather than
            // on this loop, gets a short bounded wait so the retry is prompt
            // without spinning.
            let timeout = if self.has_runnable_work() {
                Some(Duration::from_millis(0))
            } else if self.has_parked_work() {
                Some(match timeout {
                    Some(t) => t.min(PARKED_RETRY_INTERVAL),
                    None => PARKED_RETRY_INTERVAL,
                })
            } else {
                timeout
            };
            if let Err(e) = self.poll.poll(&mut events, timeout) {
                // A signal (e.g. SIGTERM/SIGHUP in the bgworker) interrupts the
                // wait; loop so `tick` observes it, exactly as with epoll_wait+EINTR.
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            for ev in events.iter() {
                let fd = ev.token().0 as RawFd;
                if fd == self.listen_fd {
                    self.accept_all();
                } else if self.bus.as_ref().map_or(false, |b| fd == b.wake_fd(self.worker_id)) {
                    // A remote worker published to a channel we subscribe to, or
                    // invalidated a key we may be tracking: drain the inbox and
                    // apply each locally (never re-broadcast: these are local-only
                    // so a cross-worker message can't ping-pong).
                    let msgs = self.bus.as_ref().unwrap().drain(self.worker_id);
                    for m in msgs {
                        match m {
                            pubsub::BusMsg::Publish(channel, msg) => {
                                self.deliver_local(&channel, &msg);
                            }
                            // -1 is not a live fd, so nothing local is skipped: the
                            // writer that made the change is on another worker.
                            pubsub::BusMsg::Invalidate(Some(key)) => {
                                self.invalidate_key(&key, -1);
                            }
                            pubsub::BusMsg::Invalidate(None) => {
                                self.invalidate_all(-1);
                            }
                        }
                    }
                } else {
                    if ev.is_readable() {
                        self.on_readable(fd, ev.is_read_closed());
                    }
                    if self.conns.contains_key(&fd) && ev.is_writable() {
                        self.flush(fd);
                    }
                }
            }
            // Publish how far persistence has committed so eviction knows which
            // referenced values are safe to drop. The minimum across rings is
            // used because sequence numbers are per-ring: conservative, and
            // exact for the default single persist shard.
            if !self.producers.is_empty() {
                let w = self
                    .producers
                    .iter()
                    .map(|p| p.committed())
                    .min()
                    .unwrap_or(0);
                self.store.set_commit_watermark(w);
            }
            // Durable tier: release replies whose ring records have committed,
            // then retry anything parked waiting for ring space to free up.
            if self.sync_ack {
                self.resolve_acks();
            }
            // Both run on every tier now: `relaxed` parks on a full ring too,
            // and any tier can have a connection that hit its per-pass budget.
            self.resume_parked();
            self.resume_runnable();
        }
    }

    /// Fold this command's acks into the connection's, keeping the highest
    /// sequence per ring.
    ///
    /// Replacing rather than merging was safe only while a connection could
    /// have one write in flight. With a pipeline it loses waits: a first write
    /// on ring 0 and a second on ring 1 would leave only ring 1's sequence, and
    /// the first write's reply would flush before its record committed.
    fn merge_acks(dst: &mut Vec<(usize, u64)>, src: Vec<(usize, u64)>) {
        for (shard, seq) in src {
            match dst.iter_mut().find(|(sh, _)| *sh == shard) {
                Some(slot) => slot.1 = slot.1.max(seq),
                None => dst.push((shard, seq)),
            }
        }
    }

    /// Whether every ring this command will write to can take its record(s).
    ///
    /// Sizes are upper bounds, deliberately. A string write persists the value
    /// it was given, so that one is exact. An aggregate write (`HSET`, `LPUSH`,
    /// `ZADD`, …) persists the *whole* post-mutation blob, whose size is not
    /// known until after the mutation we are trying to avoid, so bound it by
    /// the current blob plus every argument byte: the new blob cannot exceed
    /// what is already stored plus what is being added. Over-estimating parks
    /// slightly early, which is the safe direction.
    fn rings_have_room(
        &mut self,
        who: TenantId,
        cmd: &[u8],
        args: &[Vec<u8>],
        key_idxs: &[usize],
    ) -> bool {
        let n = self.producers.len();
        if n == 0 {
            return true;
        }
        // Release what the persistence workers have drained before judging
        // anyone's share, or a tenant would be held against bytes that left the
        // ring some time ago.
        for (p, sh) in self.producers.iter().zip(self.shares.iter_mut()) {
            sh.reclaim(p.head());
        }
        let arg_bytes: usize = args.iter().map(|a| a.len()).sum();
        let aggregate = is_aggregate_write(cmd);
        for &ki in key_idxs {
            let key = match args.get(ki) {
                Some(k) => k,
                None => continue,
            };
            // A key this policy never persists reserves nothing (#164). Without
            // this an ephemeral write parks on a ring full of somebody else's
            // durable records -- the whole point of keeping it out of the ring
            // is that a backlog it does not contribute to cannot stall it.
            if !self.durability.as_ref().map_or(true, |p| p.persists(key)) {
                continue;
            }
            let inline_bound = if aggregate {
                // current blob (if any) + everything this command could add
                let cur = self
                    .store
                    .get_typed(key)
                    .map(|(_, _, blob)| blob.len())
                    .unwrap_or(0);
                cur + arg_bytes
            } else if is_bitmap_write(cmd) {
                // A bitmap write is the one shape whose arguments say nothing
                // about how much it stores: `SETBIT k 65536 1` is a dozen bytes
                // of argument and an eight-kilobyte value. Reserve the most a
                // record can ever inline instead of measuring the arguments,
                // which would under-reserve and leave the push waiting on a
                // ring this check had just called roomy.
                INLINE_MAX
            } else {
                arg_bytes
            };
            // A record never carries more than `INLINE_MAX` of value: past that
            // the value is staged by reference and the record holds an 8-byte
            // version instead. Sizing this check by the value itself made a
            // write larger than `ring_mb` demand ring space it would never use,
            // so `has_room` could never be satisfied and the connection parked
            // forever with no error and no timeout.
            let val_bound = inline_bound.min(INLINE_MAX);
            let shard = shard_of(n, key);
            if !self.producers[shard].has_room(key.len(), val_bound) {
                return false;
            }
            // Per-tenant share (#43). Same answer as a full ring -- park and
            // retry -- so this needs no new failure mode: an over-share tenant
            // waits for its own records to drain while everyone else's writes
            // go through. Inert below half a ring, and for connections with no
            // tenant scope at all.
            let p = &self.producers[shard];
            let rec = (ring::REC_HDR + key.len() + val_bound) as u64;
            let head = p.head();
            // Recorded whether or not this write gets anywhere: a tenant a full
            // ring is shutting out holds no bytes, and counting only occupancy
            // made it invisible to its own share calculation -- which measured
            // as no improvement at all.
            self.shares[shard].note_attempt(who, head);
            if self.tenant_share
                && self.shares[shard].would_exceed(who, rec, p.used(), p.capacity(), head)
            {
                self.shares[shard].note_held(who);
                return false;
            }
        }
        true
    }

    /// Retry connections parked on a full persistence ring. Called once per
    /// event-loop pass in a sync-ack tier: the poll has a bounded timeout, so
    /// a parked connection is retried promptly without needing its own timer,
    /// and the retry is just `process` re-reading the command still sitting in
    /// `rbuf`.
    fn resume_parked(&mut self) {
        let parked: Vec<RawFd> = self
            .conns
            .iter()
            .filter(|(_, c)| c.parked)
            .map(|(fd, _)| *fd)
            .collect();
        for fd in parked {
            if let Some(c) = self.conns.get_mut(&fd) {
                c.parked = false; // re-evaluated by the pre-flight on retry
            }
            self.process(fd);
            if self.conns.contains_key(&fd) {
                self.flush(fd);
            }
        }
    }

    /// Continue connections that hit their per-pass command budget with work
    /// still buffered, and those with more to read off the socket.
    ///
    /// Needed because the poller will not report the connection readable again,
    /// so nothing else would ever come back to it. One budget's worth is served
    /// per pass, which is what interleaves a deep pipeline with everyone else's
    /// traffic instead of running it to completion first.
    fn resume_runnable(&mut self) {
        let ready: Vec<(RawFd, bool)> = self
            .conns
            .iter()
            .filter(|(_, c)| c.runnable())
            .map(|(fd, c)| (*fd, c.backlogged))
            .collect();
        for (fd, backlogged) in ready {
            // Buffered commands first; the socket is read once they have run.
            if !backlogged {
                self.on_readable(fd, false);
                continue;
            }
            self.process(fd);
            if self.conns.contains_key(&fd) {
                self.flush(fd);
            }
        }
    }

    /// True while some connection has work this loop can actually make progress
    /// on right now: commands already buffered, or bytes left in its socket, that
    /// no poll event will announce.
    ///
    /// Deliberately NOT true for a parked connection. Parked means waiting on
    /// the persist worker to free ring space, which this loop cannot hurry;
    /// treating it as runnable turns the retry into a busy spin that burns the
    /// core the persist worker and every other connection need. Measured, that
    /// spin was worth a 1.3 s tail on an unrelated connection. Parked
    /// connections get a short bounded wait instead, via `poll_timeout`. Nor for
    /// one whose client is not reading its replies: the socket turning writable
    /// is what ends that wait, and the poller reports it.
    fn has_runnable_work(&self) -> bool {
        self.conns.values().any(Conn::runnable)
    }

    /// True while a connection is parked on a full ring, so the loop should
    /// come back promptly to retry rather than sleeping out its full timeout.
    fn has_parked_work(&self) -> bool {
        self.conns.values().any(|c| c.parked)
    }

    /// Send the held reply for any connection whose durable write(s) have now
    /// committed, then resume reading that connection.
    fn resolve_acks(&mut self) {
        let ready: Vec<RawFd> = self
            .conns
            .iter()
            .filter(|(_, c)| {
                !c.ack.is_empty()
                    && c.ack.iter().all(|&(sh, seq)| {
                        self.producers.get(sh).map_or(true, |p| p.committed() >= seq)
                    })
            })
            .map(|(fd, _)| *fd)
            .collect();
        for fd in ready {
            if let Some(c) = self.conns.get_mut(&fd) {
                c.ack.clear();
            }
            self.flush(fd);
            if self.conns.contains_key(&fd) {
                self.process(fd); // handle any commands buffered behind the ack
                if self.conns.contains_key(&fd) {
                    self.flush(fd);
                }
            }
        }
    }

    fn accept_all(&mut self) {
        loop {
            let cfd = accept_nonblocking(self.listen_fd);
            if cfd < 0 {
                break; // EAGAIN
            }
            set_nodelay(cfd);
            if self
                .registry
                .register(&mut SourceFd(&cfd), Token(cfd as usize), Interest::READABLE)
                .is_err()
            {
                unsafe { libc::close(cfd) };
                continue;
            }
            let tls = match &self.tls_config {
                Some(cfg) => match rustls::ServerConnection::new(cfg.clone()) {
                    Ok(s) => Some(Box::new(s)),
                    Err(_) => {
                        let _ = self.registry.deregister(&mut SourceFd(&cfd));
                        unsafe { libc::close(cfd) };
                        continue;
                    }
                },
                None => None,
            };
            let id = self.next_client_id();
            self.client_fds.insert(id, cfd);
            self.conns.insert(
                cfd,
                Conn {
                    rbuf: Vec::with_capacity(READ_CHUNK),
                    wbuf: Vec::with_capacity(READ_CHUNK),
                    wpos: 0,
                    want_write: false,
                    closing: false,
                    peer_closed: false,
                    authed: false,
                    role: String::new(),
                    tenant: String::new(),
                    tenant_id: 0,
                    exempt: false,
                    ack: Vec::new(),
                    parked: false,
                    backlogged: false,
                    unread: false,
                    tls,
                    subs: HashSet::new(),
                    psubs: HashSet::new(),
                    ssubs: HashSet::new(),
                    in_multi: false,
                    multi_failed: false,
                    queued: Vec::new(),
                    watch: Vec::new(),
                    resp3: false,
                    track: Tracking::default(),
                    name: Vec::new(),
                    id,
                    user: None,
                    since: Instant::now(),
                    lib_name: Vec::new(),
                    lib_ver: Vec::new(),
                },
            );
        }
    }

    /// Reads what the client sent and answers it. `read_closed` is the
    /// poller's word that the client has shut down its sending side.
    ///
    /// 0.9.2 release test round 2 (R2-FF1): commands and the end of stream
    /// arrive in one read when a client sends and then half-closes. The read
    /// loop stops at a short read, and the poller is edge-triggered, so the end
    /// of stream was never read and the connection stayed open for good.
    fn on_readable(&mut self, fd: RawFd, read_closed: bool) {
        let is_tls = match self.conns.get_mut(&fd) {
            // Its last replies are on their way out and nothing more will run.
            Some(c) if c.closing => return,
            Some(c) if c.has_waiting_commands() => {
                c.unread = true;
                c.peer_closed |= read_closed;
                return;
            }
            Some(c) => {
                c.unread = false;
                c.tls.is_some()
            }
            None => return,
        };
        if is_tls {
            if self.tls_read(fd) {
                return; // connection closed during TLS read
            }
        } else {
            let mut scratch = [0u8; READ_CHUNK];
            let mut budget = READ_BUDGET;
            loop {
                if budget == 0 {
                    self.conns.get_mut(&fd).unwrap().unread = true;
                    break;
                }
                let r = unsafe {
                    libc::read(fd, scratch.as_mut_ptr() as *mut libc::c_void, scratch.len())
                };
                if r > 0 {
                    let c = self.conns.get_mut(&fd).unwrap();
                    c.rbuf.extend_from_slice(&scratch[..r as usize]);
                    budget = budget.saturating_sub(r as usize);
                    if (r as usize) < scratch.len() {
                        break; // drained the socket
                    }
                } else if r == 0 {
                    self.conns.get_mut(&fd).unwrap().peer_closed = true;
                    break;
                } else {
                    let e = io::Error::last_os_error();
                    match e.raw_os_error() {
                        Some(libc::EAGAIN) => break,
                        Some(libc::EINTR) => continue,
                        _ => {
                            self.close(fd);
                            return;
                        }
                    }
                }
            }
        }
        if read_closed {
            if let Some(c) = self.conns.get_mut(&fd) {
                c.peer_closed = true;
            }
        }
        self.process(fd);
        if self.conns.contains_key(&fd) {
            self.flush(fd);
        }
    }

    /// Pump ciphertext from the socket through the TLS session into `rbuf`
    /// (plaintext). Returns true if the connection was closed (a TLS error). An
    /// end of stream marks the client half-closed, as the plaintext path does.
    /// Handshake round-trips flow through here too; the response is sent by the
    /// subsequent `flush` (which drains `tls.wants_write()`).
    fn tls_read(&mut self, fd: RawFd) -> bool {
        enum Res {
            Ok,
            Close,
        }
        let res = {
            let c = match self.conns.get_mut(&fd) {
                Some(c) => c,
                None => return true,
            };
            let tls = c.tls.as_mut().unwrap();
            let mut sock = FdIo(fd);
            let mut eof = false;
            let mut res = Res::Ok;
            let mut tmp = [0u8; READ_CHUNK];
            let start = c.rbuf.len();
            loop {
                match tls.read_tls(&mut sock) {
                    Ok(0) => {
                        eof = true;
                        break;
                    }
                    Ok(_) => {
                        if tls.process_new_packets().is_err() {
                            res = Res::Close;
                            break;
                        }
                        // Taken after every read, not once at the end: rustls
                        // holds 16 KiB of plaintext and fails the next
                        // `read_tls` while more than that is waiting.
                        while let Ok(n) = tls.reader().read(&mut tmp) {
                            if n == 0 {
                                break;
                            }
                            c.rbuf.extend_from_slice(&tmp[..n]);
                        }
                        if c.rbuf.len() - start >= READ_BUDGET {
                            c.unread = true;
                            break;
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        res = Res::Close;
                        break;
                    }
                }
            }
            if matches!(res, Res::Ok) {
                if eof {
                    c.peer_closed = true;
                }
            }
            res
        };
        match res {
            Res::Ok => false,
            Res::Close => {
                self.close(fd);
                true
            }
        }
    }

    fn process(&mut self, fd: RawFd) {
        // A parked connection is waiting on the persist worker for ring space,
        // and `resume_parked` owns waking it. Dispatching here anyway
        // re-executes the command it is parked on -- the pre-flight may well
        // pass this time, so it applies, pushes a record and replies -- and then
        // the stale `parked` flag breaks out without consuming it, so
        // `resume_parked` executes it AGAIN. Measured: one extra ring record and
        // one extra +OK per 100k commands against a full ring. SET is idempotent
        // so it only duplicates a reply, which already desynchronises a
        // pipelining client; INCR and LPUSH would corrupt the value.
        //
        // Latent before the pre-flight covered every tier: `parked` was only
        // ever set on a sync-ack tier, where it needed the same guard and did
        // not have it.
        if self.conns.get(&fd).map(|c| c.parked).unwrap_or(true) {
            return;
        }
        // A pending durable reply no longer stops the connection being read.
        // Replies are appended to `wbuf` in command order and `flush` holds the
        // whole buffer until every outstanding ack commits, so order is
        // preserved without stalling: what used to be one write per persist
        // window per connection can now fill a window.
        //
        // The stall is kept only as a memory bound. Past MAX_HELD_REPLY_BYTES of
        // held reply the connection waits for an ack to resolve, and
        // `resolve_acks` resumes it.
        //
        // `backlogged` is what brings the loop back once there is room again.
        match self.conns.get_mut(&fd) {
            Some(c) if c.replies_full() => {
                c.backlogged = true;
                return;
            }
            Some(_) => {}
            None => return,
        }
        let mut consumed_total = 0usize;
        // Being serviced now; set again below only if the budget runs out with
        // work still buffered.
        if let Some(c) = self.conns.get_mut(&fd) {
            c.backlogged = false;
        }
        let mut dispatched = 0usize;
        // Copied out before the borrows below: `self.args` is taken mutably
        // inside the block, so `self.max_value_bytes` cannot also be read there.
        let max_value_bytes = self.max_value_bytes;
        let auth_in_force = self.auth_in_force();
        loop {
            // Parse one command and materialise its args as owned bytes, so the
            // immutable borrow of rbuf is dropped before we touch wbuf/store.
            let (parse, cmd_args) = {
                let c = match self.conns.get(&fd) {
                    Some(c) => c,
                    None => return,
                };
                let buf = &c.rbuf[consumed_total..];
                // Looked up per command: an AUTH earlier in this same buffer
                // lifts the tighter limits for what follows it.
                let limits = if auth_in_force && !c.authed {
                    Limits::unauthenticated(max_value_bytes)
                } else {
                    Limits::new(max_value_bytes)
                };
                let parse = resp::parse(buf, &mut self.args, limits);
                let cmd_args: Vec<Vec<u8>> = if let Parse::Complete { .. } = parse {
                    self.args.iter().map(|&(s, e)| buf[s..e].to_vec()).collect()
                } else {
                    Vec::new()
                };
                (parse, cmd_args)
            };
            match parse {
                Parse::Incomplete => break,
                Parse::Error => {
                    self.close(fd);
                    return;
                }
                Parse::Complete { consumed } => {
                    self.dispatch(fd, &cmd_args);
                    // Parked on a full ring: the command was neither applied
                    // nor answered, so it must stay in `rbuf` to be retried
                    // verbatim. Consuming it here would lose the write.
                    if self.conns.get(&fd).map(|c| c.parked).unwrap_or(false) {
                        break;
                    }
                    consumed_total += consumed;
                    dispatched += 1;
                    match self.conns.get_mut(&fd) {
                        None => break,
                        Some(c) if c.closing => break,
                        Some(c) if c.replies_full() => {
                            c.backlogged = true;
                            break;
                        }
                        Some(_) => {}
                    }
                    // Yield the loop to the other connections. Anything still in
                    // `rbuf` is served on the next pass; `resume_runnable`
                    // guarantees there is one without waiting for readability,
                    // since the bytes have already been read off the socket.
                    if dispatched >= MAX_COMMANDS_PER_PASS {
                        if let Some(c) = self.conns.get_mut(&fd) {
                            c.backlogged = true;
                        }
                        break;
                    }
                }
            }
        }
        if let Some(c) = self.conns.get_mut(&fd) {
            if consumed_total > 0 {
                c.rbuf.drain(..consumed_total);
            }
            // Everything a half-closed client sent is answered: close once the
            // replies are written. What is left in `rbuf` is a command it
            // never finished, which nothing more will complete.
            if c.peer_closed && !c.unread && !c.has_waiting_commands() {
                c.closing = true;
            }
        }
    }

    /// Dispatch one command (owned args); reply is appended to the conn's write
    /// buffer. `args[0]` is the command name.
    fn dispatch(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        if args.is_empty() {
            return;
        }
        let nargs = args.len();
        let mut cmd = args[0].clone();
        cmd.make_ascii_uppercase();
        let max_bulk = self.max_value_bytes;

        // ---- arity: first, as in Valkey, so no handler sees a short argv and
        // the refusal reads the same whatever the command. ----
        if let Some(msg) = arity::check(&cmd, args) {
            self.refuse_arity(fd, &cmd, &msg);
            return;
        }

        // ---- auth gate: every command, not only the keyed ones ----
        // Redis's order: arity, then authentication, then everything else. The
        // gate used to cover only commands with keys (below) and pub/sub, so a
        // client that never authenticated could still PING, DBSIZE, list every
        // key name with KEYS or SCAN, and FLUSHALL (0.9.2 release test). Only
        // the commands Redis flags no-auth get past it.
        // One lookup for the gate and the subscribe-mode check below: the
        // pub/sub handlers between them return, so nothing read here changes.
        let (authed, subscribed, resp3) = self
            .conns
            .get(&fd)
            .map(|c| (c.authed, c.subscribed(), c.resp3))
            .unwrap_or((false, false, false));
        if self.auth_in_force() && !authed && !runs_before_auth(&cmd) {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, NOAUTH);
            return;
        }

        // ---- pub/sub: handled before keyed-command scoping. Channels
        // are tenant-scoped for non-exempt authed roles (same `{tenant}:` prefix
        // as keys); the scoping is transparent: every reply/message frame echoes
        // the client's own unscoped name. ----
        match cmd.as_slice() {
            b"SUBSCRIBE" => return self.handle_subscribe(fd, args, false),
            b"PSUBSCRIBE" => return self.handle_subscribe(fd, args, true),
            b"UNSUBSCRIBE" => return self.handle_unsubscribe(fd, args, false),
            b"PUNSUBSCRIBE" => return self.handle_unsubscribe(fd, args, true),
            b"PUBLISH" => return self.handle_publish(fd, args),
            b"SSUBSCRIBE" => return self.handle_ssubscribe(fd, args),
            b"SUNSUBSCRIBE" => return self.handle_sunsubscribe(fd, args),
            b"SPUBLISH" => return self.handle_spublish(fd, args),
            _ => {}
        }
        // A RESP2 connection in subscribe mode runs only (P|S)SUBSCRIBE,
        // (P|S)UNSUBSCRIBE, PING, QUIT and RESET. Everything else is refused,
        // AUTH, HELLO and CLIENT included -- they used to be dispatched above
        // this gate and so ran anyway, which is why they now sit below it.
        //
        // RESP3 has no such restriction: pub/sub arrives out of band as push
        // frames, so there is no reply stream to confuse and redis runs any
        // command on a subscribed RESP3 connection. Verified against 7.0.15,
        // where `SET k v` after `HELLO 3` + `SUBSCRIBE` answers +OK.
        //
        // `resp3` is also the wire form for every reply below (typed nulls,
        // maps, sets, doubles and push frames), the auth-gate nil included.
        if subscribed && !resp3 && !matches!(cmd.as_slice(), b"PING" | b"QUIT" | b"RESET") {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            // Redis names the S-variants here now that they exist, and so does
            // this: a client told only about (P)SUBSCRIBE would conclude that
            // SSUBSCRIBE is what it just got refused for. It also names the
            // command it refused, `container|subcommand` where there is one --
            // this string was already being rewritten for the S-variants, and
            // leaving the other half of the same divergence in place would have
            // been a choice rather than an omission.
            let named = refused_name(&cmd, args);
            resp::error(
                out,
                &format!(
                    "ERR Can't execute '{named}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
                ),
            );
            return;
        }

        // ---- AUTH command ----
        if cmd == b"AUTH" {
            self.handle_auth(fd, args);
            return;
        }

        // ---- HELLO: RESP2/RESP3 negotiation ----
        if cmd == b"HELLO" {
            self.handle_hello(fd, args);
            return;
        }

        // ---- CLIENT (incl. TRACKING for client-side caching) ----
        if cmd == b"CLIENT" {
            self.handle_client(fd, args);
            return;
        }

        if cmd == b"QUIT" {
            let c = self.conns.get_mut(&fd).unwrap();
            resp::simple(&mut c.wbuf, "OK");
            c.closing = true; // flushed then closed by on_readable/flush
            return;
        }
        if cmd == b"PUBSUB" {
            return self.handle_pubsub(fd, args);
        }

        // ---- transactions: MULTI / EXEC / DISCARD / WATCH / UNWATCH ----
        match cmd.as_slice() {
            b"MULTI" => return self.handle_multi(fd),
            b"EXEC" => return self.handle_exec(fd),
            b"DISCARD" => return self.handle_discard(fd),
            b"WATCH" => return self.handle_watch(fd, args),
            b"UNWATCH" => {
                let c = self.conns.get_mut(&fd).unwrap();
                c.watch.clear();
                resp::simple(&mut c.wbuf, "OK");
                return;
            }
            // RESET runs rather than queueing, for the same reason DISCARD does:
            // it is one of the ways out of a transaction, so a queued RESET
            // would be a RESET you could only deliver by completing the thing
            // you were trying to abandon.
            b"RESET" => return self.handle_reset(fd),
            _ => {}
        }
        // Inside MULTI, every other command is queued (not run) and answered
        // `+QUEUED`; the queue is executed atomically by EXEC.
        if self.conns.get(&fd).map(|c| c.in_multi).unwrap_or(false) {
            let c = self.conns.get_mut(&fd).unwrap();
            c.queued.push(args.to_vec());
            resp::simple(&mut c.wbuf, "QUEUED");
            return;
        }

        // ---- keyspace ACL + forced tenant scoping for keyed commands ----
        // The gate at the top has already refused an unauthenticated
        // connection. `eff` holds the args actually used below; key positions
        // are rewritten to `{tenant}:{key}` for non-exempt authenticated roles.
        let mut eff: Vec<Vec<u8>> = Vec::new();
        let key_idxs = key_indices(&cmd, args);
        if self.auth.is_some() && !key_idxs.is_empty() {
            eff = args.to_vec();
            if let Err(d) = self.apply_auth(fd, &cmd, &key_idxs, &mut eff) {
                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                match d {
                    Deny::Perm => resp::error(
                        out,
                        "NOPERM this user has no permissions to access one of the keys used as arguments",
                    ),
                    Deny::Nil => resp::null(out, resp3),
                }
                return;
            }
        }
        // From here on, use the (possibly scoped) args.
        let args: &[Vec<u8>] = if eff.is_empty() { args } else { &eff };

        // ---- cluster routing: refuse keys this worker does not own ----
        // Checked on the tenant-scoped key, which is what gets stored, sharded
        // into a ring and persisted, so the slot here is the slot recovery will
        // route by. A multi-key command touching another worker's key is a
        // genuine CROSSSLOT: the workers are shared-nothing, so no single worker
        // can serve it.
        if let Some(r) = &self.routing {
            let mut owners = key_idxs.iter().filter_map(|&i| {
                args.get(i).map(|k| (crc16::key_owner(k, r.nworkers), i))
            });
            if let Some((first, idx)) = owners.next() {
                // All keys on one worker: serve it here, or redirect the client
                // there. Keys split across workers cannot be served by anyone.
                let split = owners.any(|(o, _)| o != first);
                if split {
                    let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                    resp::error(out, "CROSSSLOT Keys in request don't hash to the same slot");
                    return;
                }
                if first != r.index {
                    let slot = crc16::key_slot(&args[idx]);
                    let ep = r.endpoints.get(first).cloned().unwrap_or_default();
                    let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                    resp::error(out, &format!("MOVED {slot} {ep}"));
                    return;
                }
            }
        }

        let store = self.store.clone();
        let batcher = self.batcher.clone();
        let tier = self.tier;
        // Per-command, not per-instance (#164): with a durability policy set,
        // a command none of whose keys persist stages nothing and takes none
        // of the ring paths below. The drain loop re-checks per key, which is
        // what makes a multi-key command spanning both kinds come out right.
        let persist_on = self.command_persists(&key_idxs, args);
        // The tenant every record this command stages is charged to (#43).
        // Read before the `out` borrow below, which takes `self.conns` mutably.
        let who: TenantId = self.conns.get(&fd).map_or(0, |c| c.tenant_id);
        let sync_ack = self.sync_ack;
        // Tenant scope for SCAN/KEYS (None for unauthed/exempt): keys are stored
        // as `{tenant}:{key}`, so a scoped connection only sees (and only reports
        // the unscoped form of) keys under its own prefix. Computed before the
        // `out` borrow below, which takes `self` mutably.
        let scan_prefix = self.conn_prefix(fd);
        // A write to enqueue for persistence, applied after the match so
        // it does not tangle with the `out` borrow.
        let mut stages: Vec<PendingWrite> = Vec::new();
        // (ring, seq) records enqueued this command; a durable write's reply is
        // held until all of them commit.
        let mut acks: Vec<(usize, u64)> = Vec::new();

        // ---- per-tenant command rate (#43) --------------------------------
        // Placed with the ring pre-flight and not before it by accident: both
        // must run after the auth gate (so the tenant is known) and before
        // anything is mutated or replied, so that parking leaves the command
        // sitting in `rbuf` to be retried verbatim.
        //
        // Parking rather than erroring is the point. A tenant over its rate is
        // slowed, not refused, so no client learns a new error and no command is
        // lost -- the same contract a full persistence ring already has. Reads
        // are covered too: a tenant issuing only reads stages no ring records
        // and evicts nothing, so neither of the other two axes would see it at
        // all, and it can still saturate the loop.
        if self.rates.limit() > 0 && who != 0 && !self.rates.allow(who) {
            if let Some(c) = self.conns.get_mut(&fd) {
                c.parked = true;
            }
            return;
        }

        // ---- backpressure pre-flight (sync-ack tiers only) ----------------
        // Check the ring BEFORE touching the store. Applying the write first
        // and discovering afterwards that it cannot be queued leaves the
        // shared-memory store holding a value that will never be durable: the
        // client is told the write failed, the very next GET returns it, and a
        // restart loses it. Ordering the check first makes that impossible.
        //
        // The check is sound without a lock because there is one producer per
        // ring (this event loop) and the consumer only frees space, so room
        // seen here still exists at push time.
        // Every persisted tier, not only the sync-ack ones. Without this a
        // `relaxed` write met a full ring inside `push_with_backpressure`, which
        // sleeps on the event loop for up to PUSH_DEADLINE and stalls every
        // other connection on the worker while it waits. Parking blocks only the
        // connection whose write cannot fit.
        if persist_on && is_write_cmd(&cmd) {
            if !self.rings_have_room(who, &cmd, args, &key_idxs) {
                // Park: nothing mutated, nothing replied. `process` leaves the
                // command in `rbuf` and retries it once the ring drains.
                if let Some(c) = self.conns.get_mut(&fd) {
                    c.parked = true;
                }
                return;
            }
        }

        // Where this command's reply begins, so a late failure can rewind it.
        let reply_start = self.conns.get(&fd).map_or(0, |c| c.wbuf.len());
        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;

        match cmd.as_slice() {
            b"PING" => {
                // In RESP2 subscribe mode PING answers with a two-element array
                // -- `pong` and the optional argument -- because the reply
                // stream is carrying pub/sub frames and a bare `+PONG` would be
                // ambiguous against them. Outside subscribe mode, and in RESP3
                // where pub/sub arrives out of band as push frames, it is the
                // ordinary `+PONG`. All three verified against redis 7.0.15.
                // COMMAND INFO gives PING an arity of -1; the cap of one
                // argument is PING's own check, in the usual words.
                if nargs > 2 {
                    resp::error(out, &arity::message(&cmd));
                } else if subscribed && !resp3 {
                    resp::array_header(out, 2);
                    resp::bulk(out, b"pong");
                    resp::bulk(out, if nargs >= 2 { &args[1] } else { b"" });
                } else if nargs >= 2 {
                    resp::bulk(out, &args[1]);
                } else {
                    resp::simple(out, "PONG");
                }
            }
            b"QUIT" => {
                resp::simple(out, "OK");
                self.conns.get_mut(&fd).unwrap().closing = true;
            }
            // AUTH, HELLO and CLIENT are handled above this match, below the
            // subscribe-context gate.
            // Both used to answer OK to anything: SELECT 5 claimed a switch to
            // a database that does not exist, and CONFIG GET returned OK where
            // a client expects pairs (0.9.2 release test).
            b"SELECT" => select_reply(out, &args[1]),
            b"CONFIG" => config_reply(out, args, resp3),
            b"COMMAND" => {
                let specs = command_specs();
                match args.get(1).map(|a| a.to_ascii_uppercase()).as_deref() {
                    None => {
                        resp::array_header(out, specs.len());
                        for c in &specs {
                            write_command_entry(out, c);
                        }
                    }
                    Some(b"COUNT") => resp::integer(out, specs.len() as i64),
                    Some(b"INFO") => {
                        let names: Vec<Vec<u8>> =
                            args[2..].iter().map(|a| a.to_ascii_uppercase()).collect();
                        let wanted: Vec<&Vec<u8>> = names.iter().collect();
                        if wanted.is_empty() {
                            resp::array_header(out, specs.len());
                            for c in &specs {
                                write_command_entry(out, c);
                            }
                        } else {
                            resp::array_header(out, wanted.len());
                            for want in wanted {
                                match specs.iter().find(|c| c.name.as_bytes() == want.as_slice()) {
                                    Some(c) => write_command_entry(out, c),
                                    None => resp::nil_array(out),
                                }
                            }
                        }
                    }
                    // The `numkeys` commands are flagged movablekeys, so clients
                    // ask here instead of reading fixed positions. Answered from
                    // key_indices, the same function routing uses.
                    Some(b"GETKEYS") if nargs >= 3 => {
                        let sub: Vec<Vec<u8>> = args[2..].to_vec();
                        let name = sub[0].to_ascii_uppercase();
                        let idxs = key_indices(&name, &sub);
                        if idxs.is_empty() {
                            resp::error(out, "ERR The command has no key arguments");
                        } else {
                            resp::array_header(out, idxs.len());
                            for i in idxs {
                                resp::bulk(out, &sub[i]);
                            }
                        }
                    }
                    Some(b"DOCS") => resp::map_header(out, 0, resp3),
                    _ => resp::array_header(out, 0),
                }
            }
            b"DBSIZE" => {
                let total = match &scan_prefix {
                    Some(pfx) => count_keys_with_prefix(&store, pfx),
                    None => {
                        let mut total = 0i64;
                        for p in 0..store.num_partitions() {
                            total += store.stats(p).entries as i64;
                        }
                        total
                    }
                };
                resp::integer(out, total);
            }
            b"GET" => {
                if nargs < 2 {
                    resp::error(out, &arity::message(b"get"));
                    return;
                }
                if !check_string(&store, &args[1], out) {
                    return;
                }
                match store.get(&args[1]) {
                    Lookup::Hit(v) => resp::bulk(out, v),
                    Lookup::Miss => resp::null(out, resp3),
                }
            }
            b"SET" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"set"));
                    return;
                }
                // Options, then the expiry, then the key, in Valkey's order: a
                // malformed option is a syntax error whatever else is wrong, and
                // a refused expiry is refused before the key is looked at.
                // Unknown options are a syntax error too; accepting and ignoring
                // one is how `SET k v KEEPTTL` once silently dropped the TTL.
                let Some(opts) = expiry::parse_string_opts(&args[3..], StringCmd::Set) else {
                    resp::error(out, bitmap::ERR_SYNTAX);
                    return;
                };
                // The deadline the user asked for, in store micros (0 = none).
                let asked = match opts.expire.map(|(opt, arg)| opt.deadline_ms(arg, Rule::Set)) {
                    None => 0,
                    Some(Ok(ms)) => expiry::deadline_micros(ms),
                    Some(Err(why)) => return resp::error(out, &why.message("set")),
                };
                // Only the option-bearing forms need the prior value; a plain
                // `SET k v` must not pay for a lookup and a copy on the hot path.
                let needs_existing = opts.get || opts.nx || opts.xx || opts.keep_ttl;
                let existing = if needs_existing {
                    store.get_typed(&args[1]).map(|(k, e, v)| (k, e, v.to_vec()))
                } else {
                    None
                };
                // GET reports the previous value, and it must be a string.
                if opts.get {
                    if let Some((kind, _, _)) = &existing {
                        if *kind != b's' as u32 {
                            resp::error(
                                out,
                                "WRONGTYPE Operation against a key holding the wrong kind of value",
                            );
                            return;
                        }
                    }
                }
                let present = existing.is_some();
                if (opts.nx && present) || (opts.xx && !present) {
                    // Not set. GET still reports the old value; otherwise nil.
                    match (opts.get, &existing) {
                        (true, Some((_, _, v))) => resp::bulk(out, v),
                        _ => resp::null(out, resp3),
                    }
                    return;
                }
                // KEEPTTL retains the current deadline. The parser refuses it
                // alongside EX/PX/EXAT/PXAT, so the two never compete.
                let exp = match &existing {
                    Some((_, cur, _)) if opts.keep_ttl => *cur,
                    _ => asked,
                };
                if !wrote(out, store.set_at(&args[1], &args[2], exp)) {
                    return;
                }
                match (opts.get, &existing) {
                    (true, Some((_, _, v))) => resp::bulk(out, v),
                    (true, None) => resp::null(out, resp3),
                    _ => resp::simple(out, "OK"),
                }
                durable_log(&batcher, tier, &args[1], &args[2]);
                if persist_on {
                    stages.push((args[1].clone(), args[2].clone(), exp, b's'));
                }
            }
            b"SETNX" => {
                let exists = matches!(store.get(&args[1]), Lookup::Hit(_));
                let n = if exists {
                    0
                } else {
                    if !wrote(out, store.set(&args[1], &args[2], 0)) {
                        return;
                    }
                    durable_log(&batcher, tier, &args[1], &args[2]);
                    if persist_on {
                        stages.push((args[1].clone(), args[2].clone(), 0, b's'));
                    }
                    1
                };
                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                resp::integer(out, n);
            }
            b"GETSET" => {
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let old = match store.get(&args[1]) {
                    Lookup::Hit(v) => Some(v.to_vec()),
                    Lookup::Miss => None,
                };
                if !wrote(out, store.set(&args[1], &args[2], 0)) {
                    return;
                }
                durable_log(&batcher, tier, &args[1], &args[2]);
                if persist_on {
                    stages.push((args[1].clone(), args[2].clone(), 0, b's'));
                }
                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                match old {
                    Some(v) => resp::bulk(out, &v),
                    None => resp::null(out, resp3),
                }
            }
            b"DEL" | b"UNLINK" => {
                let mut count = 0i64;
                for a in &args[1..] {
                    if store.del(a) {
                        count += 1;
                        // The tombstone follows the same predicate as the
                        // write, so a key that never entered a ring never
                        // leaves one either. Rows left behind by a prefix moved
                        // from durable to ephemeral are handled where they are
                        // actually a problem -- recovery skips them, and
                        // supacache.prune_undurable() removes them -- rather
                        // than by pushing a ring record for every ephemeral
                        // DEL, which the pre-flight above deliberately reserves
                        // no room for and which would therefore sleep the event
                        // loop against a full ring.
                        if persist_on && Self::policy_persists(&self.durability, a) {
                            // propagate the delete so it does not resurrect on
                            // crash recovery (key is already tenant-scoped in eff)
                            if let Some(sa) =
                                shard_push(&self.producers, &mut self.shares, who, a, b"", DELETE_TOMBSTONE, b's')
                            {
                                if Self::holds_reply(&self.durability, sync_ack, a) {
                                    acks.push(sa);
                                }
                            }
                        }
                    }
                }
                resp::integer(out, count);
            }
            b"EXISTS" => {
                let mut count = 0i64;
                for a in &args[1..] {
                    if matches!(store.get(a), Lookup::Hit(_)) {
                        count += 1;
                    }
                }
                resp::integer(out, count);
            }
            b"TTL" | b"PTTL" => {
                if nargs != 2 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                match store.get_typed(&args[1]) {
                    None => resp::integer(out, -2), // no such key
                    Some((_, 0, _)) => resp::integer(out, -1), // key exists, no TTL
                    Some((_, exp, _)) => {
                        let ms = (exp - now_micros()).max(0) / 1000;
                        if cmd == b"PTTL" {
                            resp::integer(out, ms);
                        } else {
                            resp::integer(out, (ms + 500) / 1000); // round to seconds
                        }
                    }
                }
            }
            b"EXPIRE" | b"PEXPIRE" | b"EXPIREAT" | b"PEXPIREAT" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                // Valkey's order: the options, the number, the overflow checks,
                // and only then the key. A refused value is refused even for a
                // key that does not exist.
                let cond = match ExpireCond::parse(&args[3..]) {
                    Ok(c) => c,
                    Err(e) => return resp::error(out, &e),
                };
                let (opt, name) = match cmd.as_slice() {
                    b"EXPIRE" => (ExpireOpt::Ex, "expire"),
                    b"PEXPIRE" => (ExpireOpt::Px, "pexpire"),
                    b"EXPIREAT" => (ExpireOpt::ExAt, "expireat"),
                    _ => (ExpireOpt::PxAt, "pexpireat"),
                };
                let deadline = match opt.deadline_ms(&args[2], Rule::Expire) {
                    Ok(ms) => ms,
                    Err(why) => return resp::error(out, &why.message(name)),
                };
                // Only a condition needs the current expiry; without one,
                // `set_expiry` alone answers whether the key exists.
                if cond != ExpireCond::default() {
                    let current = match store.get_typed(&args[1]) {
                        None => return resp::integer(out, 0),
                        Some((_, exp, _)) => (exp != 0).then(|| exp / 1000),
                    };
                    if !cond.allows(deadline, current) {
                        return resp::integer(out, 0);
                    }
                }
                // A deadline at or before now deletes the key, as in Valkey.
                let existed = store.set_expiry(&args[1], expiry::deadline_micros(deadline));
                // Persist the new expiry (or a tombstone, if `exp` was in the past
                // and deleted the key) so it survives crash recovery on the durable
                // tiers rather than reverting to the last SET's TTL.
                if existed && persist_on {
                    stages.push(stage_current_state(&store, &args[1]));
                }
                resp::integer(out, if existed { 1 } else { 0 });
            }
            b"PERSIST" => {
                if nargs != 2 {
                    resp::error(out, &arity::message(b"persist"));
                    return;
                }
                // 1 only if the key exists AND had a TTL to remove.
                let had_ttl = matches!(store.get_typed(&args[1]), Some((_, exp, _)) if exp != 0);
                if had_ttl {
                    store.set_expiry(&args[1], 0);
                    // Persist the cleared expiry through to the durable tier.
                    if persist_on {
                        stages.push(stage_current_state(&store, &args[1]));
                    }
                }
                resp::integer(out, if had_ttl { 1 } else { 0 });
            }
            b"SCAN" => {
                if nargs < 2 {
                    resp::error(out, &arity::message(b"scan"));
                    return;
                }
                // Deliberately NOT resp::arg_int (#150). Redis reads a SCAN
                // cursor with strtoull, not string2ll, so `SCAN 00` and
                // `SCAN +0` are both accepted there -- verified against redis
                // 7.0.15. Tightening this to match the rest of the surface
                // would be a new divergence, not a fix.
                let cursor: u64 =
                    std::str::from_utf8(&args[1]).ok().and_then(|t| t.parse().ok()).unwrap_or(0);
                let mut pattern: Option<&[u8]> = None;
                let mut count: usize = 10;
                let mut i = 2;
                while i + 1 < nargs {
                    match args[i].to_ascii_uppercase().as_slice() {
                        b"MATCH" => pattern = Some(&args[i + 1]),
                        b"COUNT" => {
                            count = uint_arg!(out, &args[i + 1]).max(1);
                        }
                        _ => {}
                    }
                    i += 2;
                }
                let (next, raw) = store.scan(cursor, count);
                let mut facing: Vec<&[u8]> = Vec::new();
                for k in &raw {
                    let f: &[u8] = match &scan_prefix {
                        Some(pfx) => {
                            if !k.starts_with(pfx.as_slice()) {
                                continue;
                            }
                            &k[pfx.len()..]
                        }
                        None => k.as_slice(),
                    };
                    if let Some(pat) = pattern {
                        if !glob_match(pat, f) {
                            continue;
                        }
                    }
                    facing.push(f);
                }
                resp::array_header(out, 2);
                resp::bulk(out, next.to_string().as_bytes());
                resp::array_header(out, facing.len());
                for f in facing {
                    resp::bulk(out, f);
                }
            }
            b"KEYS" => {
                if nargs != 2 {
                    resp::error(out, &arity::message(b"keys"));
                    return;
                }
                let pattern = &args[1];
                let mut facing: Vec<Vec<u8>> = Vec::new();
                let mut cursor = 0u64;
                loop {
                    let (next, raw) = store.scan(cursor, 256);
                    for k in raw {
                        let f: &[u8] = match &scan_prefix {
                            Some(pfx) => {
                                if !k.starts_with(pfx.as_slice()) {
                                    continue;
                                }
                                &k[pfx.len()..]
                            }
                            None => k.as_slice(),
                        };
                        if glob_match(pattern, f) {
                            facing.push(f.to_vec());
                        }
                    }
                    if next == 0 {
                        break;
                    }
                    cursor = next;
                }
                resp::array_header(out, facing.len());
                for f in &facing {
                    resp::bulk(out, f);
                }
            }
            b"INCR" | b"DECR" | b"INCRBY" | b"DECRBY" => {
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let mut by: i64 = if cmd == b"INCRBY" || cmd == b"DECRBY" {
                    int_arg!(out, &args[2])
                } else {
                    1
                };
                if cmd == b"DECR" || cmd == b"DECRBY" {
                    by = -by;
                }
                match store.incr(&args[1], by) {
                    Some(v) => {
                        resp::integer(out, v);
                        let s = itoa(v);
                        durable_log(&batcher, tier, &args[1], &s);
                        if persist_on {
                            stages.push((args[1].clone(), s, 0, b's'));
                        }
                    }
                    None => resp::error(out, "ERR value is not an integer or out of range"),
                }
            }
            b"MGET" => {
                if nargs < 2 {
                    resp::error(out, &arity::message(b"mget"));
                    return;
                }
                resp::array_header(out, nargs - 1);
                for k in &args[1..] {
                    match store.get_typed(k) {
                        // miss OR non-string -> nil; MGET never errors on WRONGTYPE
                        Some((crate::store::KIND_STR, _, v)) => resp::bulk(out, v),
                        _ => resp::null(out, resp3),
                    }
                }
            }
            b"MSET" => {
                if nargs < 3 || (nargs - 1) % 2 != 0 {
                    resp::error(out, &arity::message(b"mset"));
                    return;
                }
                let mut i = 1;
                while i + 1 < nargs {
                    if !wrote(out, store.set(&args[i], &args[i + 1], 0)) {
                        return;
                    }
                    durable_log(&batcher, tier, &args[i], &args[i + 1]);
                    if persist_on {
                        stages.push((args[i].clone(), args[i + 1].clone(), 0, b's'));
                    }
                    i += 2;
                }
                resp::simple(out, "OK");
            }
            b"MSETNX" => {
                if nargs < 3 || (nargs - 1) % 2 != 0 {
                    resp::error(out, &arity::message(b"msetnx"));
                    return;
                }
                // All-or-nothing: set only if NONE of the keys already exist.
                let mut any = false;
                let mut i = 1;
                while i + 1 < nargs {
                    if matches!(store.get(&args[i]), Lookup::Hit(_)) {
                        any = true;
                        break;
                    }
                    i += 2;
                }
                if any {
                    resp::integer(out, 0);
                } else {
                    let mut i = 1;
                    while i + 1 < nargs {
                        if !wrote(out, store.set(&args[i], &args[i + 1], 0)) {
                            return;
                        }
                        durable_log(&batcher, tier, &args[i], &args[i + 1]);
                        if persist_on {
                            stages.push((args[i].clone(), args[i + 1].clone(), 0, b's'));
                        }
                        i += 2;
                    }
                    resp::integer(out, 1);
                }
            }
            b"SETEX" | b"PSETEX" => {
                // SETEX key seconds value / PSETEX key millis value
                let (opt, name) = match cmd.as_slice() {
                    b"PSETEX" => (ExpireOpt::Px, "psetex"),
                    _ => (ExpireOpt::Ex, "setex"),
                };
                if nargs != 4 {
                    resp::error(out, &arity::message(name.as_bytes()));
                    return;
                }
                // SET EX / SET PX underneath, as in Valkey, so the same
                // boundaries: positive, and no overflow converting the unit or
                // adding the current time.
                let exp = match opt.deadline_ms(&args[2], Rule::Set) {
                    Ok(ms) => expiry::deadline_micros(ms),
                    Err(why) => return resp::error(out, &why.message(name)),
                };
                if !wrote(out, store.set_at(&args[1], &args[3], exp)) {
                    return;
                }
                resp::simple(out, "OK");
                durable_log(&batcher, tier, &args[1], &args[3]);
                if persist_on {
                    stages.push((args[1].clone(), args[3].clone(), exp, b's'));
                }
            }
            b"GETDEL" => {
                if !check_string(&store, &args[1], out) {
                    return;
                }
                match store.get(&args[1]) {
                    Lookup::Hit(v) => {
                        let val = v.to_vec();
                        store.del(&args[1]);
                        resp::bulk(out, &val);
                        if persist_on {
                            stages.push((args[1].clone(), Vec::new(), DELETE_TOMBSTONE, b's'));
                        }
                    }
                    Lookup::Miss => resp::null(out, resp3),
                }
            }
            b"GETEX" => {
                // GETEX key [EX s | PX ms | EXAT ts | PXAT ms | PERSIST]
                if nargs < 2 {
                    resp::error(out, &arity::message(b"getex"));
                    return;
                }
                // Valkey's order: the options (a syntax error even for a missing
                // key), then the key, its type, and only then the expiry value,
                // so a missing key answers nil whatever number came with it.
                let Some(opts) = expiry::parse_string_opts(&args[2..], StringCmd::GetEx) else {
                    resp::error(out, bitmap::ERR_SYNTAX);
                    return;
                };
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let Some((_, _, v)) = store.get_typed(&args[1]) else {
                    return resp::null(out, resp3);
                };
                let val = v.to_vec();
                // Some(0) clears the expiry; a deadline already past deletes the key.
                let new_exp = match opts.expire.map(|(opt, arg)| opt.deadline_ms(arg, Rule::Set)) {
                    Some(Ok(ms)) => Some(expiry::deadline_micros(ms)),
                    Some(Err(why)) => return resp::error(out, &why.message("getex")),
                    None => opts.persist.then_some(0),
                };
                if let Some(e) = new_exp {
                    store.set_expiry(&args[1], e);
                    // Persist the new expiry (GETEX EX/PX/EXAT/PXAT/PERSIST) so it
                    // survives crash recovery on the durable tiers.
                    if persist_on {
                        stages.push(stage_current_state(&store, &args[1]));
                    }
                }
                resp::bulk(out, &val);
            }
            b"APPEND" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"append"));
                    return;
                }
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let (mut buf, exp) = match store.get_typed(&args[1]) {
                    Some((_, e, v)) => (v.to_vec(), e),
                    None => (Vec::new(), 0),
                };
                buf.extend_from_slice(&args[2]);
                let ttl = if exp > 0 { (exp - now_micros()).max(1) } else { 0 };
                if !wrote(out, store.set(&args[1], &buf, ttl)) {
                    return;
                }
                resp::integer(out, buf.len() as i64);
                durable_log(&batcher, tier, &args[1], &buf);
                if persist_on {
                    stages.push((args[1].clone(), buf, if exp > 0 { exp } else { 0 }, b's'));
                }
            }
            b"STRLEN" => {
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let len = match store.get(&args[1]) {
                    Lookup::Hit(v) => v.len() as i64,
                    Lookup::Miss => 0,
                };
                resp::integer(out, len);
            }
            b"GETRANGE" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"getrange"));
                    return;
                }
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let v = match store.get(&args[1]) {
                    Lookup::Hit(v) => v.to_vec(),
                    Lookup::Miss => Vec::new(),
                };
                let (s, e) = (
                    resp::arg_int(&args[2]),
                    resp::arg_int(&args[3]),
                );
                match (s, e) {
                    (Some(s), Some(e)) => resp::bulk(out, substr(&v, s, e)),
                    _ => resp::error(out, "ERR value is not an integer or out of range"),
                }
            }
            b"SETRANGE" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"setrange"));
                    return;
                }
                if !check_string(&store, &args[1], out) {
                    return;
                }
                // Two different refusals, as redis has: a malformed offset is
                // "not an integer", a well-formed negative one is "out of
                // range". Collapsing them would tell a client with a signed
                // offset that its number was unparseable.
                let off: usize = match resp::arg_int(&args[2]) {
                    Some(v) if v >= 0 => v as usize,
                    Some(_) => {
                        resp::error(out, "ERR offset is out of range");
                        return;
                    }
                    None => {
                        resp::error(out, "ERR value is not an integer or out of range");
                        return;
                    }
                };
                let (mut buf, exp) = match store.get_typed(&args[1]) {
                    Some((_, e, v)) => (v.to_vec(), e),
                    None => (Vec::new(), 0),
                };
                if args[3].is_empty() {
                    // no-op write: just report current length
                    resp::integer(out, buf.len() as i64);
                    return;
                }
                let end = off + args[3].len();
                // Same amplification as SETBIT: `SETRANGE k 536870910 x` is 23
                // bytes and half a gigabyte, so the same guard, before the
                // resize below rather than after it.
                if !fits_arena(&store, end as u64, out) {
                    return;
                }
                if buf.len() < end {
                    buf.resize(end, 0); // zero-pad the gap, as Redis does
                }
                buf[off..end].copy_from_slice(&args[3]);
                let ttl = if exp > 0 { (exp - now_micros()).max(1) } else { 0 };
                if !wrote(out, store.set(&args[1], &buf, ttl)) {
                    return;
                }
                resp::integer(out, buf.len() as i64);
                durable_log(&batcher, tier, &args[1], &buf);
                if persist_on {
                    stages.push((args[1].clone(), buf, if exp > 0 { exp } else { 0 }, b's'));
                }
            }
            // ---- bitmaps -----------------------------------------------------
            // A bitmap is a string addressed by bit, so every one of these reads
            // and writes an ordinary `KIND_STR` value and stages exactly what
            // APPEND/SETRANGE stage: the whole new value, kind `s`, with the
            // key's existing expiry preserved. Nothing here is a new storage
            // shape, a new persistence path or a new recovery path.
            //
            // Argument validation runs before the WRONGTYPE check throughout,
            // which is the order Redis uses: `SETBIT hash bogus 1` reports the
            // bad offset, not the wrong type.
            b"SETBIT" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"setbit"));
                    return;
                }
                let off = match bitmap::bit_offset(&args[2], max_bulk, 1, false) {
                    Ok(o) => o,
                    Err(e) => {
                        resp::error(out, e);
                        return;
                    }
                };
                let bit = match bitmap::parse_int(&args[3]) {
                    Some(0) => false,
                    Some(1) => true,
                    _ => {
                        resp::error(out, bitmap::ERR_BIT_VALUE);
                        return;
                    }
                };
                if !check_string(&store, &args[1], out) {
                    return;
                }
                // Before building the value, not after: see `fits_arena`.
                if !fits_arena(&store, (off >> 3) + 1, out) {
                    return;
                }
                let (mut buf, exp) = match store.get_typed(&args[1]) {
                    Some((_, e, v)) => (v.to_vec(), e),
                    None => (Vec::new(), 0),
                };
                let old = bitmap::set_bit(&mut buf, off, bit);
                let ttl = if exp > 0 { (exp - now_micros()).max(1) } else { 0 };
                if !wrote(out, store.set(&args[1], &buf, ttl)) {
                    return;
                }
                resp::integer(out, old);
                durable_log(&batcher, tier, &args[1], &buf);
                if persist_on {
                    stages.push((args[1].clone(), buf, if exp > 0 { exp } else { 0 }, b's'));
                }
            }
            b"GETBIT" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"getbit"));
                    return;
                }
                let off = match bitmap::bit_offset(&args[2], max_bulk, 1, false) {
                    Ok(o) => o,
                    Err(e) => {
                        resp::error(out, e);
                        return;
                    }
                };
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let bit = match store.get(&args[1]) {
                    Lookup::Hit(v) => bitmap::get_bit(v, off),
                    Lookup::Miss => 0,
                };
                resp::integer(out, bit);
            }
            b"BITCOUNT" => {
                // BITCOUNT key [start end [BYTE|BIT]]
                if !check_string(&store, &args[1], out) {
                    return;
                }
                // Borrowed, not copied: a read must not duplicate a bitmap
                // that may be megabytes.
                let buf = match store.get(&args[1]) {
                    Lookup::Hit(v) => v,
                    // A missing key answers 0 before the range is even parsed,
                    // as Redis does: `BITCOUNT missing garbage` is not an error.
                    Lookup::Miss => {
                        resp::integer(out, 0);
                        return;
                    }
                };
                let (start, end, unit) = if nargs == 2 {
                    (0, -1, bitmap::Unit::Byte)
                } else if nargs == 4 || nargs == 5 {
                    let (s, e) = match (bitmap::parse_int(&args[2]), bitmap::parse_int(&args[3])) {
                        (Some(s), Some(e)) => (s, e),
                        _ => {
                            resp::error(out, bitmap::ERR_NOT_INT);
                            return;
                        }
                    };
                    let unit = match args.get(4) {
                        None => bitmap::Unit::Byte,
                        Some(a) => match bitmap::parse_unit(a) {
                            Some(u) => u,
                            None => {
                                resp::error(out, bitmap::ERR_SYNTAX);
                                return;
                            }
                        },
                    };
                    (s, e, unit)
                } else {
                    resp::error(out, bitmap::ERR_SYNTAX);
                    return;
                };
                let range = bitmap::resolve_range(buf.len(), start, end, unit);
                resp::integer(out, bitmap::count(buf, range));
            }
            b"BITPOS" => {
                // BITPOS key bit [start [end [BYTE|BIT]]]
                if nargs < 3 {
                    resp::error(out, &arity::message(b"bitpos"));
                    return;
                }
                // Past the unit argument there is nothing left to mean, and
                // Redis calls that a syntax error rather than an arity one.
                if nargs > 6 {
                    resp::error(out, bitmap::ERR_SYNTAX);
                    return;
                }
                let bit = match bitmap::parse_int(&args[2]) {
                    Some(0) => false,
                    Some(1) => true,
                    _ => {
                        resp::error(out, bitmap::ERR_BIT_ARG);
                        return;
                    }
                };
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let buf = match store.get(&args[1]) {
                    Lookup::Hit(v) => v,
                    // A missing key is an infinite run of zeros: the first clear
                    // bit is 0 and there is no set bit. Answered before the
                    // range is parsed, as Redis does.
                    Lookup::Miss => {
                        resp::integer(out, if bit { -1 } else { 0 });
                        return;
                    }
                };
                let start = match args.get(3) {
                    None => 0,
                    Some(a) => match bitmap::parse_int(a) {
                        Some(v) => v,
                        None => {
                            resp::error(out, bitmap::ERR_NOT_INT);
                            return;
                        }
                    },
                };
                let end_given = nargs >= 5;
                let end = match args.get(4) {
                    None => -1,
                    Some(a) => match bitmap::parse_int(a) {
                        Some(v) => v,
                        None => {
                            resp::error(out, bitmap::ERR_NOT_INT);
                            return;
                        }
                    },
                };
                let unit = match args.get(5) {
                    None => bitmap::Unit::Byte,
                    Some(a) => match bitmap::parse_unit(a) {
                        Some(u) => u,
                        None => {
                            resp::error(out, bitmap::ERR_SYNTAX);
                            return;
                        }
                    },
                };
                match bitmap::resolve_range(buf.len(), start, end, unit) {
                    None => resp::integer(out, -1),
                    Some((first, last)) => match bitmap::pos(buf, bit, first, last) {
                        Some(p) => resp::integer(out, p as i64),
                        // Looking for a clear bit and finding none: without an
                        // explicit end the value is treated as zero-padded on
                        // the right, so the answer is the first bit past it.
                        // With one, the range really did hold no clear bit.
                        None if !bit && !end_given => resp::integer(out, (buf.len() * 8) as i64),
                        None => resp::integer(out, -1),
                    },
                }
            }
            b"BITOP" => {
                // BITOP AND|OR|XOR|NOT destkey srckey [srckey …]
                if nargs < 4 {
                    resp::error(out, &arity::message(b"bitop"));
                    return;
                }
                let op = match bitmap::parse_bitop(&args[1]) {
                    Some(o) => o,
                    None => {
                        resp::error(out, bitmap::ERR_SYNTAX);
                        return;
                    }
                };
                if op == bitmap::BitOp::Not && nargs != 4 {
                    resp::error(out, bitmap::ERR_BITOP_NOT);
                    return;
                }
                let mut srcs: Vec<Vec<u8>> = Vec::with_capacity(nargs - 3);
                for k in &args[3..] {
                    if !check_string(&store, k, out) {
                        return;
                    }
                    // A missing source is an empty string, which is what makes
                    // AND against one produce zeros rather than the operand.
                    srcs.push(match store.get(k) {
                        Lookup::Hit(v) => v.to_vec(),
                        Lookup::Miss => Vec::new(),
                    });
                }
                let res = bitmap::apply_bitop(op, &srcs);
                // An empty result deletes the destination instead of storing a
                // zero-length value, including when it had a value before.
                if res.is_empty() {
                    store.del(&args[2]);
                    resp::integer(out, 0);
                    if persist_on {
                        stages.push((args[2].clone(), Vec::new(), DELETE_TOMBSTONE, b's'));
                    }
                    return;
                }
                if !wrote(out, store.set(&args[2], &res, 0)) {
                    return;
                }
                resp::integer(out, res.len() as i64);
                durable_log(&batcher, tier, &args[2], &res);
                if persist_on {
                    stages.push((args[2].clone(), res, 0, b's'));
                }
            }
            b"BITFIELD" | b"BITFIELD_RO" => {
                if nargs < 2 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let readonly = cmd.as_slice() == b"BITFIELD_RO";
                // Every operation is parsed before any is applied, so a syntax
                // error in the last one leaves the value untouched.
                let ops = match bitmap::parse_bitfield(args, max_bulk, readonly) {
                    Ok(o) => o,
                    Err(e) => {
                        resp::error(out, e);
                        return;
                    }
                };
                if !check_string(&store, &args[1], out) {
                    return;
                }
                // The farthest byte any write in this command reaches, checked
                // before the value is grown to reach it: see `fits_arena`.
                if let Some(end) = ops.iter().filter(|o| o.is_write()).map(|o| o.end_byte()).max() {
                    if !fits_arena(&store, end, out) {
                        return;
                    }
                }
                let (mut buf, exp) = match store.get_typed(&args[1]) {
                    Some((_, e, v)) => (v.to_vec(), e),
                    None => (Vec::new(), 0),
                };
                let results = bitmap::apply_bitfield(&mut buf, &ops);
                // A command with no write operations never creates or extends
                // the key, so it stages nothing either.
                let wrote_any = ops.iter().any(|o| o.is_write());
                if wrote_any {
                    let ttl = if exp > 0 { (exp - now_micros()).max(1) } else { 0 };
                    if !wrote(out, store.set(&args[1], &buf, ttl)) {
                        return;
                    }
                }
                resp::array_header(out, results.len());
                for r in &results {
                    match r {
                        Some(v) => resp::integer(out, *v),
                        // OVERFLOW FAIL refused this write; the element is nil.
                        None => resp::null(out, resp3),
                    }
                }
                if wrote_any {
                    durable_log(&batcher, tier, &args[1], &buf);
                    if persist_on {
                        stages.push((args[1].clone(), buf, if exp > 0 { exp } else { 0 }, b's'));
                    }
                }
            }
            b"INCRBYFLOAT" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"incrbyfloat"));
                    return;
                }
                if !check_string(&store, &args[1], out) {
                    return;
                }
                let (cur, exp) = match store.get_typed(&args[1]) {
                    Some((_, e, v)) => {
                        match std::str::from_utf8(v).ok().and_then(|t| t.trim().parse::<f64>().ok()) {
                            Some(f) => (f, e),
                            None => {
                                resp::error(out, "ERR value is not a valid float");
                                return;
                            }
                        }
                    }
                    None => (0.0, 0),
                };
                let by = match std::str::from_utf8(&args[2]).ok().and_then(|t| t.trim().parse::<f64>().ok()) {
                    Some(f) => f,
                    None => {
                        resp::error(out, "ERR value is not a valid float");
                        return;
                    }
                };
                let nv = cur + by;
                if !nv.is_finite() {
                    resp::error(out, "ERR increment would produce NaN or Infinity");
                    return;
                }
                let s = aggr::fmt_score(nv).into_bytes();
                let ttl = if exp > 0 { (exp - now_micros()).max(1) } else { 0 };
                if !wrote(out, store.set(&args[1], &s, ttl)) {
                    return;
                }
                resp::bulk(out, &s);
                durable_log(&batcher, tier, &args[1], &s);
                if persist_on {
                    stages.push((args[1].clone(), s, if exp > 0 { exp } else { 0 }, b's'));
                }
            }
            // ---- key-space management -----------------------------
            b"RENAME" | b"RENAMENX" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let src = args[1].clone();
                let dst = args[2].clone();
                let (kind, exp, blob) = match store.get_typed(&src) {
                    Some((k, e, v)) => (k, e, v.to_vec()),
                    None => {
                        resp::error(out, "ERR no such key");
                        return;
                    }
                };
                let dst_exists = matches!(store.get_typed(&dst), Some(_));
                if cmd == b"RENAMENX" && (dst_exists || src == dst) {
                    // NX: refuse if the destination is already taken.
                    resp::integer(out, 0);
                    return;
                }
                if src == dst {
                    // RENAME onto itself is a no-op that still validates existence.
                    resp::simple(out, "OK");
                    return;
                }
                if !wrote(out, store.set_typed(&dst, &blob, remaining_ttl(exp), kind)) {
                    return;
                }
                store.del(&src);
                if persist_on {
                    stages.push((dst, blob, if exp > 0 { exp } else { 0 }, kind as u8));
                    stages.push((src, Vec::new(), DELETE_TOMBSTONE, b's'));
                }
                if cmd == b"RENAMENX" {
                    resp::integer(out, 1);
                } else {
                    resp::simple(out, "OK");
                }
            }
            b"COPY" => {
                // COPY source destination [REPLACE] [DB n]
                if nargs < 3 {
                    resp::error(out, &arity::message(b"copy"));
                    return;
                }
                let replace = args[3..]
                    .iter()
                    .any(|a| a.eq_ignore_ascii_case(b"REPLACE"));
                let (kind, exp, blob) = match store.get_typed(&args[1]) {
                    Some((k, e, v)) => (k, e, v.to_vec()),
                    None => {
                        resp::integer(out, 0);
                        return;
                    }
                };
                if !replace && matches!(store.get_typed(&args[2]), Some(_)) {
                    resp::integer(out, 0);
                    return;
                }
                if !wrote(out, store.set_typed(&args[2], &blob, remaining_ttl(exp), kind)) {
                    return;
                }
                if persist_on {
                    stages.push((args[2].clone(), blob, if exp > 0 { exp } else { 0 }, kind as u8));
                }
                resp::integer(out, 1);
            }
            b"TOUCH" => {
                // Count the keys that exist (a get refreshes the CLOCK ref bit).
                let mut count = 0i64;
                for a in &args[1..] {
                    if matches!(store.get(a), Lookup::Hit(_)) {
                        count += 1;
                    }
                }
                resp::integer(out, count);
            }
            b"RANDOMKEY" => {
                // Pick a live key, returned in its client-facing (unscoped) form.
                // Start the scan at a time-seeded position so repeated calls do not
                // always return the same key, wrapping to the head once if needed.
                let stride = store.num_partitions() as u64;
                let total = stride.max(1);
                let mut start = (now_micros() as u64).wrapping_mul(0x9E3779B97F4A7C15) % total;
                let mut chosen: Option<Vec<u8>> = None;
                for _ in 0..2 {
                    let mut cursor = start;
                    loop {
                        let (next, raw) = store.scan(cursor, 128);
                        for k in &raw {
                            let f: &[u8] = match &scan_prefix {
                                Some(pfx) => {
                                    if !k.starts_with(pfx.as_slice()) {
                                        continue;
                                    }
                                    &k[pfx.len()..]
                                }
                                None => k.as_slice(),
                            };
                            chosen = Some(f.to_vec());
                            break;
                        }
                        if chosen.is_some() || next == 0 {
                            break;
                        }
                        cursor = next;
                    }
                    if chosen.is_some() {
                        break;
                    }
                    start = 0; // second pass from the head to cover the wrap
                }
                match chosen {
                    Some(k) => resp::bulk(out, &k),
                    None => resp::null(out, resp3),
                }
            }
            b"EXPIRETIME" | b"PEXPIRETIME" => {
                if nargs != 2 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                match store.get_typed(&args[1]) {
                    None => resp::integer(out, -2),          // no such key
                    Some((_, 0, _)) => resp::integer(out, -1), // exists, no expiry
                    Some((_, exp, _)) => {
                        let ms = exp / 1_000;
                        if cmd == b"PEXPIRETIME" {
                            resp::integer(out, ms);
                        } else {
                            // Rounded to the nearest second, as TTL is.
                            resp::integer(out, (ms + 500) / 1000);
                        }
                    }
                }
            }
            b"OBJECT" => {
                // OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ key  (+ HELP)
                let sub = args.get(1).map(|a| a.to_ascii_uppercase());
                match sub.as_deref() {
                    Some(b"HELP") => {
                        resp::array_header(out, 1);
                        resp::bulk(out, b"OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ <key>");
                    }
                    Some(b"ENCODING") | Some(b"REFCOUNT") | Some(b"IDLETIME") | Some(b"FREQ")
                        if nargs >= 3 =>
                    {
                        match store.get_typed(&args[2]) {
                            None => resp::error(out, "ERR no such key"),
                            Some((kind, _, v)) => match sub.as_deref() {
                                Some(b"ENCODING") => {
                                    resp::bulk(out, crate::store::encoding_name(kind, v));
                                }
                                Some(b"REFCOUNT") => resp::integer(out, 1),
                                _ => resp::integer(out, 0), // IDLETIME / FREQ
                            },
                        }
                    }
                    _ => resp::error(
                        out,
                        "ERR Unknown OBJECT subcommand or wrong number of arguments",
                    ),
                }
            }
            // ---- server / admin -----------------------------------
            b"ECHO" => {
                if nargs != 2 {
                    resp::error(out, &arity::message(b"echo"));
                    return;
                }
                resp::bulk(out, &args[1]);
            }
            b"TIME" => {
                let us = now_micros();
                resp::array_header(out, 2);
                resp::bulk(out, (us / 1_000_000).to_string().as_bytes());
                resp::bulk(out, (us % 1_000_000).to_string().as_bytes());
            }
            b"INFO" => {
                let mut keys = 0u64;
                let mut used = 0u64;
                for p in 0..store.num_partitions() {
                    let st = store.stats(p);
                    keys += st.entries;
                    used += st.data_used;
                }
                // Clients decide whether to speak cluster from `redis_mode` /
                // `cluster_enabled`, so these must track slot routing exactly.
                let clustered = self.routing.is_some();
                let mode = if clustered { "cluster" } else { "standalone" };
                let cluster_enabled = u8::from(clustered);
                let body = format!(
                    "# Server\r\nredis_version:7.4.0\r\nredis_mode:{mode}\r\nos:Linux\r\narch_bits:64\r\n\
                     # Clients\r\nblocked_clients:0\r\n\
                     # Memory\r\nused_memory:{used}\r\nmaxmemory:0\r\n\
                     # Persistence\r\nloading:0\r\n\
                     # Replication\r\nrole:master\r\nconnected_slaves:0\r\n\
                     # Cluster\r\ncluster_enabled:{cluster_enabled}\r\n\
                     # Keyspace\r\ndb0:keys={keys},expires=0,avg_ttl=0\r\n"
                );
                // Per-tenant persistence-ring usage (#43). Worker-local by
                // nature: this worker owns the producer end of its rings, so
                // this is what THIS worker has in flight, which is also the
                // scope the fairness decision is made at.
                let mut body = body;
                let rows = tenant_ring_usage(&self.shares, &self.tenant_names, who);
                let throttles: Vec<(TenantId, u64)> = self
                    .rates
                    .throttled_tenants()
                    .into_iter()
                    .filter(|(t, _)| who == 0 || *t == who)
                    .collect();
                // Measured cache-arena usage per tenant (#102). Scoped the same
                // way as the ring rows: a tenant sees only its own. Reported
                // whether or not a budget is configured, because knowing whether
                // any deployment actually has this problem is useful before
                // deciding to enforce anything about it.
                let arena: Vec<(String, u64, u64)> = self
                    .store
                    .tenant_usage()
                    .into_iter()
                    .filter_map(|(scope, bytes, entries)| {
                        let label = String::from_utf8_lossy(
                            scope.strip_suffix(b":").unwrap_or(&scope),
                        )
                        .to_string();
                        let id = share::tenant_id(&label);
                        if who != 0 && id != who {
                            return None;
                        }
                        Some((sanitize_label(&label), bytes, entries))
                    })
                    .collect();
                if !rows.is_empty() || !throttles.is_empty() || !arena.is_empty() {
                    body.push_str("# Tenants\r\n");
                    for (name, bytes, entries) in &arena {
                        body.push_str(&format!(
                            "tenant_{name}_arena:bytes={bytes},entries={entries}\r\n"
                        ));
                    }
                    for (ring, name, bytes, held) in rows {
                        body.push_str(&format!(
                            "tenant_{name}_ring{ring}:inflight_bytes={bytes},held={held}\r\n"
                        ));
                    }
                    for (id, n) in throttles {
                        let name = self
                            .tenant_names
                            .get(&id)
                            .map(|s| sanitize_label(s))
                            .unwrap_or_else(|| format!("x{id:016x}"));
                        body.push_str(&format!("tenant_{name}_rate:throttled={n}\r\n"));
                    }
                }
                resp::bulk(out, body.as_bytes());
            }
            // ---- cluster topology discovery ----
            // Cluster clients bootstrap by asking for the slot map before they
            // will route anything, so MOVED alone is not enough to make them
            // work: without these they fail at connect. Only served when slot
            // routing is on (persisted, workers > 1). Advertising a slot map a
            // single-worker or ephemeral deployment does not enforce would be a
            // lie the client then routes by.
            b"CLUSTER" => {
                let sub = args.get(1).map(|a| a.to_ascii_uppercase()).unwrap_or_default();
                let r = match &self.routing {
                    Some(r) => r,
                    None => {
                        // Redis's own wording when built without cluster support.
                        match sub.as_slice() {
                            b"KEYSLOT" if nargs >= 3 => {
                                resp::integer(out, crc16::key_slot(&args[2]) as i64)
                            }
                            b"INFO" => resp::bulk(
                                out,
                                b"cluster_enabled:0\r\ncluster_state:ok\r\ncluster_slots_assigned:0\r\n",
                            ),
                            _ => resp::error(out, "ERR This instance has cluster support disabled"),
                        }
                        return;
                    }
                };
                let n = r.nworkers;
                match sub.as_slice() {
                    // [[start, end, [ip, port, id, metadata]], …], one range per
                    // worker, no replicas (a worker's standby is Postgres's own).
                    b"SLOTS" => {
                        resp::array_header(out, n);
                        for w in 0..n {
                            let (lo, hi) = crc16::slot_range(w, n);
                            let (ip, port) = r.host_port(w);
                            resp::array_header(out, 3);
                            resp::integer(out, lo as i64);
                            resp::integer(out, hi as i64 - 1); // CLUSTER SLOTS is inclusive
                            resp::array_header(out, 4);
                            resp::bulk(out, ip.as_bytes());
                            resp::integer(out, port as i64);
                            resp::bulk(out, r.node_id(w).as_bytes());
                            resp::array_header(out, 0);
                        }
                    }
                    b"SHARDS" => {
                        resp::array_header(out, n);
                        for w in 0..n {
                            let (lo, hi) = crc16::slot_range(w, n);
                            let (ip, port) = r.host_port(w);
                            resp::map_header(out, 2, resp3);
                            resp::bulk(out, b"slots");
                            resp::array_header(out, 2);
                            resp::integer(out, lo as i64);
                            resp::integer(out, hi as i64 - 1);
                            resp::bulk(out, b"nodes");
                            resp::array_header(out, 1);
                            resp::map_header(out, 7, resp3);
                            resp::bulk(out, b"id");
                            resp::bulk(out, r.node_id(w).as_bytes());
                            resp::bulk(out, b"port");
                            resp::integer(out, port as i64);
                            resp::bulk(out, b"ip");
                            resp::bulk(out, ip.as_bytes());
                            resp::bulk(out, b"endpoint");
                            resp::bulk(out, ip.as_bytes());
                            resp::bulk(out, b"role");
                            resp::bulk(out, b"master");
                            resp::bulk(out, b"replication-offset");
                            resp::integer(out, 0);
                            resp::bulk(out, b"health");
                            resp::bulk(out, b"online");
                        }
                    }
                    // nodes.conf line format; lettuce and Jedis parse this one.
                    b"NODES" => {
                        let mut body = String::new();
                        for w in 0..n {
                            let (lo, hi) = crc16::slot_range(w, n);
                            let (ip, port) = r.host_port(w);
                            let flags = if w == r.index { "myself,master" } else { "master" };
                            body.push_str(&format!(
                                "{} {}:{}@{} {} - 0 0 {} connected {}-{}\n",
                                r.node_id(w),
                                ip,
                                port,
                                port as u32 + 10_000, // conventional cluster bus port
                                flags,
                                w,
                                lo,
                                hi - 1,
                            ));
                        }
                        resp::bulk(out, body.as_bytes());
                    }
                    b"MYID" => resp::bulk(out, r.node_id(r.index).as_bytes()),
                    b"INFO" => {
                        let body = format!(
                            "cluster_enabled:1\r\ncluster_state:ok\r\ncluster_slots_assigned:{}\r\n\
                             cluster_slots_ok:{}\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:0\r\n\
                             cluster_known_nodes:{n}\r\ncluster_size:{n}\r\ncluster_current_epoch:{n}\r\n\
                             cluster_my_epoch:{}\r\n",
                            crc16::NUM_SLOTS,
                            crc16::NUM_SLOTS,
                            r.index,
                        );
                        resp::bulk(out, body.as_bytes());
                    }
                    b"KEYSLOT" if nargs >= 3 => {
                        resp::integer(out, crc16::key_slot(&args[2]) as i64)
                    }
                    b"COUNTKEYSINSLOT" => resp::integer(out, 0),
                    // Topology is fixed by pg_keyspace.workers, so there is no
                    // resharding surface to expose.
                    _ => resp::error(
                        out,
                        "ERR Unknown CLUSTER subcommand or wrong number of arguments",
                    ),
                }
            }
            b"MEMORY" => {
                match args.get(1).map(|a| a.to_ascii_uppercase()).as_deref() {
                    Some(b"USAGE") if nargs >= 3 => match store.get_typed(&args[2]) {
                        None => resp::null(out, resp3),
                        // rough estimate: value + key bytes + fixed entry overhead
                        Some((_, _, v)) => {
                            resp::integer(out, (v.len() + args[2].len() + 64) as i64)
                        }
                    },
                    Some(b"DOCTOR") => resp::bulk(out, b"Sam, I detected a few issues in this Redis instance memory implants:\n\n * No issues detected.\n"),
                    _ => resp::error(
                        out,
                        "ERR Unknown MEMORY subcommand or wrong number of arguments",
                    ),
                }
            }
            b"DEBUG" => {
                // Enough of DEBUG for tooling/tests; nothing mutates state.
                match args.get(1).map(|a| a.to_ascii_uppercase()).as_deref() {
                    Some(b"OBJECT") if nargs >= 3 => match store.get_typed(&args[2]) {
                        None => resp::error(out, "ERR no such key"),
                        Some((_, _, v)) => resp::simple(
                            out,
                            &format!(
                                "Value at:0x0 refcount:1 encoding:raw serializedlength:{} lru:0 lru_seconds_idle:0",
                                v.len()
                            ),
                        ),
                    },
                    // DEBUG SLEEP would block the single-threaded loop, so only a
                    // sleep of nothing is done. Everything else used to answer
                    // OK too, a sleep or a RELOAD that never happened.
                    Some(b"SLEEP") if args.get(2).map(Vec::as_slice) == Some(b"0") => {
                        resp::simple(out, "OK")
                    }
                    Some(sub) => resp::error(
                        out,
                        &format!(
                            "ERR DEBUG {} is not supported",
                            String::from_utf8_lossy(sub)
                        ),
                    ),
                    None => resp::error(out, &arity::message(b"debug")),
                }
            }
            b"FLUSHALL" | b"FLUSHDB" => {
                // Collect first, then delete, so we don't mutate mid-scan. A scoped
                // (tenant) connection only clears its own prefix; an unscoped/exempt
                // connection clears everything.
                let mut victims: Vec<Vec<u8>> = Vec::new();
                let mut cursor = 0u64;
                loop {
                    let (next, raw) = store.scan(cursor, 512);
                    for k in raw {
                        match &scan_prefix {
                            Some(pfx) if !k.starts_with(pfx.as_slice()) => continue,
                            _ => victims.push(k),
                        }
                    }
                    if next == 0 {
                        break;
                    }
                    cursor = next;
                }
                for k in &victims {
                    store.del(k);
                    // Same predicate as DEL, for the same reason.
                    if persist_on && Self::policy_persists(&self.durability, k) {
                        if let Some(sa) =
                            shard_push(&self.producers, &mut self.shares, who, k, b"", DELETE_TOMBSTONE, b's')
                        {
                            if Self::holds_reply(&self.durability, sync_ack, k) {
                                acks.push(sa);
                            }
                        }
                    }
                }
                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                resp::simple(out, "OK");
            }
            // ---- TYPE + hashes ------------------------------------
            b"TYPE" => {
                if nargs < 2 {
                    resp::error(out, &arity::message(b"type"));
                } else {
                    let t = match store.get_typed(&args[1]) {
                        None => "none",
                        Some((kind, _, _)) => crate::store::type_name(kind),
                    };
                    resp::simple(out, t);
                }
            }
            b"HSET" | b"HMSET" => {
                // HSET key field value [field value ...]
                if nargs < 4 || (nargs - 2) % 2 != 0 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let (mut h, exp) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let mut added = 0i64;
                let mut i = 2;
                while i + 1 < nargs {
                    if h.set(&args[i], &args[i + 1]) {
                        added += 1;
                    }
                    i += 2;
                }
                if !wrote(out, store.set_typed(&args[1], &h.encode(), remaining_ttl(exp), KIND_HASH)) {
                    return;
                }
                if cmd == b"HMSET" {
                    resp::simple(out, "OK");
                } else {
                    resp::integer(out, added);
                }
            }
            b"HSETNX" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"hsetnx"));
                    return;
                }
                let (mut h, exp) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                if h.get(&args[2]).is_some() {
                    resp::integer(out, 0);
                } else {
                    h.set(&args[2], &args[3]);
                    if !wrote(out, store.set_typed(&args[1], &h.encode(), remaining_ttl(exp), KIND_HASH)) {
                        return;
                    }
                    resp::integer(out, 1);
                }
            }
            b"HGET" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"hget"));
                    return;
                }
                let raw = match hash_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                match raw.and_then(|b| aggr::hash_probe(b, &args[2])) {
                    Some(v) => resp::bulk(out, v),
                    None => resp::null(out, resp3),
                }
            }
            b"HMGET" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"hmget"));
                    return;
                }
                let raw = match hash_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::array_header(out, nargs - 2);
                for f in &args[2..] {
                    match raw.and_then(|b| aggr::hash_probe(b, f)) {
                        Some(v) => resp::bulk(out, v),
                        None => resp::null(out, resp3),
                    }
                }
            }
            b"HDEL" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"hdel"));
                    return;
                }
                let (mut h, exp) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let mut removed = 0i64;
                for f in &args[2..] {
                    if h.del(f) {
                        removed += 1;
                    }
                }
                if h.is_empty() {
                    store.del(&args[1]); // Redis drops an emptied hash
                } else {
                    if !wrote(out, store.set_typed(&args[1], &h.encode(), remaining_ttl(exp), KIND_HASH)) {
                        return;
                    }
                }
                resp::integer(out, removed);
            }
            b"HGETALL" => {
                let (h, _) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::map_header(out, h.len(), resp3); // RESP3 map, RESP2 flat array
                for (f, v) in &h.entries {
                    resp::bulk(out, f);
                    resp::bulk(out, v);
                }
            }
            b"HKEYS" | b"HVALS" => {
                let (h, _) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::array_header(out, h.len());
                for (f, v) in &h.entries {
                    resp::bulk(out, if cmd == b"HKEYS" { f } else { v });
                }
            }
            b"HLEN" => {
                let raw = match hash_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::integer(out, raw.map(aggr::hash_count).unwrap_or(0) as i64);
            }
            b"HEXISTS" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"hexists"));
                    return;
                }
                let raw = match hash_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::integer(out, i64::from(raw.and_then(|b| aggr::hash_probe(b, &args[2])).is_some()));
            }
            b"HSTRLEN" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"hstrlen"));
                    return;
                }
                let raw = match hash_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::integer(
                    out,
                    raw.and_then(|b| aggr::hash_probe(b, &args[2])).map(|v| v.len()).unwrap_or(0) as i64,
                );
            }
            b"HINCRBY" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"hincrby"));
                    return;
                }
                let by: i64 = match resp::arg_int(&args[3]) {
                    Some(n) => n,
                    None => {
                        resp::error(out, "ERR value is not an integer or out of range");
                        return;
                    }
                };
                let (mut h, exp) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let cur: i64 = match h.get(&args[2]) {
                    None => 0,
                    Some(v) => match resp::arg_int(v) {
                        Some(n) => n,
                        None => {
                            resp::error(out, "ERR hash value is not an integer");
                            return;
                        }
                    },
                };
                let next = cur + by;
                h.set(&args[2], &itoa(next));
                if !wrote(out, store.set_typed(&args[1], &h.encode(), remaining_ttl(exp), KIND_HASH)) {
                    return;
                }
                resp::integer(out, next);
            }
            // ---- lists --------------------------------------------
            b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let xonly = cmd == b"LPUSHX" || cmd == b"RPUSHX";
                let left = cmd == b"LPUSH" || cmd == b"LPUSHX";
                let (mut l, exp) = match load_list(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                if xonly && l.is_empty() {
                    resp::integer(out, 0); // *PUSHX no-ops on a missing key
                    return;
                }
                for v in &args[2..] {
                    if left {
                        l.lpush(v);
                    } else {
                        l.rpush(v);
                    }
                }
                let n = l.len() as i64;
                if !save_list(&store, &args[1], &l, exp, out) {
                    return;
                }
                resp::integer(out, n);
            }
            b"LPOP" | b"RPOP" => {
                if nargs < 2 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                // optional count argument (Redis 6.2+): returns an array
                let count: Option<i64> = if nargs >= 3 {
                    match resp::arg_int(&args[2]) {
                        Some(n) if n >= 0 => Some(n),
                        _ => {
                            resp::error(out, "ERR value is out of range, must be positive");
                            return;
                        }
                    }
                } else {
                    None
                };
                let (mut l, exp) = match load_list(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let left = cmd == b"LPOP";
                match count {
                    None => {
                        let popped = if left { l.lpop() } else { l.rpop() };
                        match popped {
                            Some(v) => resp::bulk(out, &v),
                            None => resp::null(out, resp3),
                        }
                    }
                    Some(c) => {
                        if l.is_empty() {
                            resp::null(out, resp3);
                            return;
                        }
                        let mut taken = Vec::new();
                        for _ in 0..c {
                            match if left { l.lpop() } else { l.rpop() } {
                                Some(v) => taken.push(v),
                                None => break,
                            }
                        }
                        resp::array_header(out, taken.len());
                        for v in &taken {
                            resp::bulk(out, v);
                        }
                    }
                }
                if !save_list(&store, &args[1], &l, exp, out) {
                    return;
                }
            }
            b"LLEN" => {
                let raw = match list_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::integer(out, raw.map(aggr::list_len).unwrap_or(0) as i64);
            }
            b"LINDEX" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"lindex"));
                    return;
                }
                let i: i64 = int_arg!(out, &args[2]);
                let raw = match list_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let hit = raw.and_then(|b| {
                    let n = aggr::list_len(b) as i64;
                    let idx = if i < 0 { n + i } else { i };
                    if idx >= 0 && idx < n {
                        aggr::list_get(b, idx as usize)
                    } else {
                        None
                    }
                });
                match hit {
                    Some(v) => resp::bulk(out, v),
                    None => resp::null(out, resp3),
                }
            }
            b"LRANGE" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"lrange"));
                    return;
                }
                let start: i64 = int_arg!(out, &args[2]);
                let stop: i64 = int_arg!(out, &args[3]);
                let raw = match list_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                match raw {
                    None => resp::array_header(out, 0),
                    Some(b) => {
                        let (lo, hi) = aggr::rank_bounds(aggr::list_len(b), start, stop);
                        resp::array_header(out, hi - lo);
                        for idx in lo..hi {
                            if let Some(v) = aggr::list_get(b, idx) {
                                resp::bulk(out, v);
                            }
                        }
                    }
                }
            }
            b"LSET" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"lset"));
                    return;
                }
                let i: i64 = int_arg!(out, &args[2]);
                let (mut l, exp) = match load_list(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                if l.is_empty() {
                    resp::error(out, "ERR no such key");
                    return;
                }
                match l.real_index(i) {
                    Some(idx) => {
                        l.items[idx] = args[3].clone();
                        if !save_list(&store, &args[1], &l, exp, out) {
                            return;
                        }
                        resp::simple(out, "OK");
                    }
                    None => resp::error(out, "ERR index out of range"),
                }
            }
            b"LTRIM" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"ltrim"));
                    return;
                }
                let start: i64 = int_arg!(out, &args[2]);
                let stop: i64 = int_arg!(out, &args[3]);
                let (mut l, exp) = match load_list(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let (lo, hi) = l.range_bounds(start, stop);
                l.items = l.items[lo..hi].to_vec();
                if !save_list(&store, &args[1], &l, exp, out) {
                    return;
                }
                resp::simple(out, "OK");
            }
            // ---- sorted sets --------------------------------------
            b"ZADD" => {
                // ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]
                //
                // Flags may appear in any order and may interleave (`INCR NX`,
                // `NX CH INCR` are both accepted by redis), so they are read as
                // a set until the first token that is not one.
                if nargs < 4 {
                    resp::error(out, &arity::message(b"zadd"));
                    return;
                }
                let mut i = 2;
                let (mut nx, mut xx, mut ch) = (false, false, false);
                let (mut gt, mut lt, mut incr) = (false, false, false);
                while i < nargs {
                    match args[i].to_ascii_uppercase().as_slice() {
                        b"NX" => { nx = true; i += 1; }
                        b"XX" => { xx = true; i += 1; }
                        b"GT" => { gt = true; i += 1; }
                        b"LT" => { lt = true; i += 1; }
                        b"CH" => { ch = true; i += 1; }
                        b"INCR" => { incr = true; i += 1; }
                        _ => break,
                    }
                }
                if nx && xx {
                    resp::error(out, "ERR XX and NX options at the same time are not compatible");
                    return;
                }
                // GT/LT ask "only if the new score beats the old one", which NX
                // ("only if there is no old one") cannot also be true of. XX is
                // compatible with both and is not part of this check.
                if (gt && lt) || (nx && (gt || lt)) {
                    resp::error(
                        out,
                        "ERR GT, LT, and/or NX options at the same time are not compatible",
                    );
                    return;
                }
                if i >= nargs || (nargs - i) % 2 != 0 {
                    resp::error(out, "ERR syntax error");
                    return;
                }
                if incr && nargs - i != 2 {
                    resp::error(
                        out,
                        "ERR INCR option supports a single increment-element pair",
                    );
                    return;
                }
                // Every score is validated before the set is touched, so a bad
                // one in the middle leaves the earlier pairs unapplied.
                let mut pairs: Vec<(f64, &[u8])> = Vec::new();
                let mut j = i;
                while j + 1 < nargs {
                    match aggr::parse_score(&args[j]) {
                        Some(s) => pairs.push((s, &args[j + 1])),
                        None => {
                            resp::error(out, "ERR value is not a valid float");
                            return;
                        }
                    }
                    j += 2;
                }
                let (mut z, exp) = match load_zset(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };

                if incr {
                    // INCR answers the resulting score rather than a count, and
                    // answers NIL whenever a flag blocked the write. A blocked
                    // INCR must not create the key either, so nothing is saved
                    // on that path.
                    let (by, m) = pairs[0];
                    let cur = z.score(m);
                    if (nx && cur.is_some()) || (xx && cur.is_none()) {
                        resp::null(out, resp3);
                        return;
                    }
                    let next = match cur {
                        Some(c) => match aggr::incr_score(c, by) {
                            Some(v) => v,
                            None => {
                                resp::error(out, "ERR resulting score is not a number (NaN)");
                                return;
                            }
                        },
                        // A member that is not there yet takes the increment AS
                        // its score: `0.0 + -0.0` is `+0.0` in IEEE, and redis
                        // reports the sign here.
                        None if by.is_nan() => {
                            resp::error(out, "ERR resulting score is not a number (NaN)");
                            return;
                        }
                        None => by,
                    };
                    // GT/LT compare the RESULT against the old score, and only
                    // where there is an old score: on a missing member they add
                    // it, exactly as they do without INCR.
                    if let Some(c) = cur {
                        if (gt && !(next > c)) || (lt && !(next < c)) {
                            resp::null(out, resp3);
                            return;
                        }
                    }
                    z.add(m, next);
                    if !save_zset(&store, &args[1], &z, exp, out) {
                        return;
                    }
                    resp::double(out, &aggr::fmt_score(next), resp3);
                    return;
                }

                let (mut added, mut changed) = (0i64, 0i64);
                for (s, m) in pairs {
                    let cur = z.score(m);
                    let exists = cur.is_some();
                    if (nx && exists) || (xx && !exists) {
                        continue;
                    }
                    // A GT/LT that does not beat the current score is a no-op,
                    // and a no-op counts as neither added nor changed -- so
                    // `ZADD k GT CH 1 m` over a score of 7 answers 0.
                    if let Some(c) = cur {
                        if (gt && !(s > c)) || (lt && !(s < c)) {
                            continue;
                        }
                    }
                    let (was_added, was_changed) = z.add(m, s);
                    if was_added {
                        added += 1;
                    }
                    if was_changed {
                        changed += 1;
                    }
                }
                if !save_zset(&store, &args[1], &z, exp, out) {
                    return;
                }
                resp::integer(out, if ch { changed } else { added });
            }
            b"ZSCORE" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"zscore"));
                    return;
                }
                let raw = match zset_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                match raw.and_then(|b| aggr::zset_score(b, &args[2])) {
                    Some(s) => resp::double(out, &aggr::fmt_score(s), resp3),
                    None => resp::null(out, resp3),
                }
            }
            b"ZMSCORE" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"zmscore"));
                    return;
                }
                let raw = match zset_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::array_header(out, nargs - 2);
                for m in &args[2..] {
                    match raw.and_then(|b| aggr::zset_score(b, m)) {
                        Some(s) => resp::double(out, &aggr::fmt_score(s), resp3),
                        None => resp::null(out, resp3),
                    }
                }
            }
            b"ZCARD" => {
                let raw = match zset_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::integer(out, raw.map(aggr::zset_card).unwrap_or(0) as i64);
            }
            b"ZREM" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"zrem"));
                    return;
                }
                let (mut z, exp) = match load_zset(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let mut removed = 0i64;
                for m in &args[2..] {
                    if z.remove(m) {
                        removed += 1;
                    }
                }
                if !save_zset(&store, &args[1], &z, exp, out) {
                    return;
                }
                resp::integer(out, removed);
            }
            b"ZINCRBY" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"zincrby"));
                    return;
                }
                let by = match aggr::parse_score(&args[2]) {
                    Some(s) => s,
                    None => {
                        resp::error(out, "ERR value is not a valid float");
                        return;
                    }
                };
                let (mut z, exp) = match load_zset(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                // Checked before the member is touched: an increment that
                // would refuse must leave the set exactly as it found it.
                //
                // A member that is not there yet takes the increment AS its
                // score, rather than 0 + it. IEEE says `0.0 + -0.0` is `+0.0`,
                // so adding to an implicit zero erases the sign that redis
                // reports here: `ZINCRBY z -0 m` on a fresh member answers
                // "-0" there. The stored score is normalised either way.
                let next = match z.score(&args[3]) {
                    Some(cur) => match aggr::incr_score(cur, by) {
                        Some(v) => v,
                        None => {
                            resp::error(out, "ERR resulting score is not a number (NaN)");
                            return;
                        }
                    },
                    None if by.is_nan() => {
                        resp::error(out, "ERR resulting score is not a number (NaN)");
                        return;
                    }
                    None => by,
                };
                z.add(&args[3], next);
                if !save_zset(&store, &args[1], &z, exp, out) {
                    return;
                }
                resp::double(out, &aggr::fmt_score(next), resp3);
            }
            b"ZRANK" | b"ZREVRANK" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let raw = match zset_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let (card, rank) = match raw {
                    Some(b) => (aggr::zset_card(b), aggr::zset_rank(b, &args[2])),
                    None => (0, None),
                };
                match rank {
                    Some(r) => {
                        let r = if cmd == b"ZREVRANK" { card - 1 - r } else { r };
                        resp::integer(out, r as i64);
                    }
                    None => resp::null(out, resp3),
                }
            }
            b"ZRANGE" | b"ZREVRANGE" => {
                if nargs < 4 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let start: i64 = int_arg!(out, &args[2]);
                let stop: i64 = int_arg!(out, &args[3]);
                let withscores = args[4..].iter().any(|a| a.eq_ignore_ascii_case(b"WITHSCORES"));
                let rev = cmd == b"ZREVRANGE"
                    || args[4..].iter().any(|a| a.eq_ignore_ascii_case(b"REV"));
                let raw = match zset_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let items: Vec<(Vec<u8>, f64)> = match raw {
                    None => Vec::new(),
                    Some(b) => {
                        let card = aggr::zset_card(b);
                        let (lo, hi) = aggr::rank_bounds(card, start, stop);
                        if rev {
                            // reversed[lo..hi] maps to ascending [card-hi, card-lo), reversed
                            let mut v = aggr::zset_range_by_rank(b, card - hi, card - lo);
                            v.reverse();
                            v
                        } else {
                            aggr::zset_range_by_rank(b, lo, hi)
                        }
                    }
                };
                if withscores {
                    reply_scored(out, &items, resp3, resp3);
                } else {
                    resp::array_header(out, items.len());
                    for (m, _) in &items {
                        resp::bulk(out, m);
                    }
                }
            }
            b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" => {
                if nargs < 4 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let rev = cmd == b"ZREVRANGEBYSCORE";
                // for REV, args are (max min); normalise to (min, max)
                let (minb, maxb) = if rev { (&args[3], &args[2]) } else { (&args[2], &args[3]) };
                let (min, max) = match (aggr::ScoreBound::parse(minb), aggr::ScoreBound::parse(maxb)) {
                    (Some(a), Some(b)) => (a, b),
                    _ => {
                        resp::error(out, "ERR min or max is not a float");
                        return;
                    }
                };
                let withscores = args[4..].iter().any(|a| a.eq_ignore_ascii_case(b"WITHSCORES"));
                // optional LIMIT offset count
                // Signed: redis accepts `LIMIT -1 1` and answers with nothing.
                let mut offset = 0i64;
                let mut count: Option<usize> = None;
                for w in 4..nargs {
                    if args[w].eq_ignore_ascii_case(b"LIMIT") && w + 2 < nargs {
                        offset = int_arg!(out, &args[w + 1]);
                        let c: i64 = int_arg!(out, &args[w + 2]);
                        count = if c < 0 { None } else { Some(c as usize) };
                    }
                }
                let raw = match zset_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let mut items = match raw {
                    Some(b) => aggr::zset_range_by_score(b, &min, &max),
                    None => Vec::new(),
                };
                if rev {
                    items.reverse();
                }
                let items: Vec<_> = if offset < 0 { Vec::new() } else {
                    items.into_iter().skip(offset as usize).take(count.unwrap_or(usize::MAX)).collect()
                };
                if withscores {
                    reply_scored(out, &items, resp3, resp3);
                } else {
                    resp::array_header(out, items.len());
                    for (m, _) in &items {
                        resp::bulk(out, m);
                    }
                }
            }
            b"ZCOUNT" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"zcount"));
                    return;
                }
                let (min, max) = match (aggr::ScoreBound::parse(&args[2]), aggr::ScoreBound::parse(&args[3])) {
                    (Some(a), Some(b)) => (a, b),
                    _ => {
                        resp::error(out, "ERR min or max is not a float");
                        return;
                    }
                };
                let raw = match zset_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::integer(out, raw.map(|b| aggr::zset_count(b, &min, &max)).unwrap_or(0) as i64);
            }
            // ---- aggregate gaps: hash ------------------------------
            b"HINCRBYFLOAT" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"hincrbyfloat"));
                    return;
                }
                let by = match aggr::parse_score(&args[3]) {
                    Some(f) => f,
                    None => {
                        resp::error(out, "ERR value is not a valid float");
                        return;
                    }
                };
                let (mut h, exp) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let cur = match h.get(&args[2]) {
                    None => 0.0,
                    Some(v) => match aggr::parse_score(v) {
                        Some(f) => f,
                        None => {
                            resp::error(out, "ERR hash value is not a float");
                            return;
                        }
                    },
                };
                let nv = cur + by;
                if !nv.is_finite() {
                    resp::error(out, "ERR increment would produce NaN or Infinity");
                    return;
                }
                let s = aggr::fmt_score(nv);
                h.set(&args[2], s.as_bytes());
                if !wrote(out, store.set_typed(&args[1], &h.encode(), remaining_ttl(exp), KIND_HASH)) {
                    return;
                }
                resp::bulk(out, s.as_bytes());
            }
            b"HRANDFIELD" => {
                // HRANDFIELD key [count [WITHVALUES]]
                if nargs < 2 {
                    resp::error(out, &arity::message(b"hrandfield"));
                    return;
                }
                let (h, _) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                if nargs < 3 {
                    if h.is_empty() {
                        resp::null(out, resp3);
                    } else {
                        let i = (rng_next(&mut rand_seed()) as usize) % h.len();
                        resp::bulk(out, &h.entries[i].0);
                    }
                    return;
                }
                let count: i64 =
                    int_arg!(out, &args[2]);
                let withvals = nargs >= 4 && args[3].eq_ignore_ascii_case(b"WITHVALUES");
                if h.is_empty() || count == 0 {
                    resp::array_header(out, 0);
                    return;
                }
                let idx = pick_indices(h.len(), count, rand_seed());
                if withvals && resp3 {
                    // RESP3 pairs each field with its value as a two-element array.
                    resp::array_header(out, idx.len());
                    for i in idx {
                        resp::array_header(out, 2);
                        resp::bulk(out, &h.entries[i].0);
                        resp::bulk(out, &h.entries[i].1);
                    }
                } else {
                    resp::array_header(out, idx.len() * if withvals { 2 } else { 1 });
                    for i in idx {
                        resp::bulk(out, &h.entries[i].0);
                        if withvals {
                            resp::bulk(out, &h.entries[i].1);
                        }
                    }
                }
            }
            // ---- aggregate gaps: list ------------------------------
            b"LINSERT" => {
                // LINSERT key BEFORE|AFTER pivot element
                if nargs != 5 {
                    resp::error(out, &arity::message(b"linsert"));
                    return;
                }
                let before = match args[2].to_ascii_uppercase().as_slice() {
                    b"BEFORE" => true,
                    b"AFTER" => false,
                    _ => {
                        resp::error(out, "ERR syntax error");
                        return;
                    }
                };
                let (mut l, exp) = match load_list(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                if l.is_empty() {
                    resp::integer(out, 0); // key does not exist
                    return;
                }
                match l.items.iter().position(|v| v == &args[3]) {
                    Some(idx) => {
                        let at = if before { idx } else { idx + 1 };
                        l.items.insert(at, args[4].clone());
                        let n = l.len() as i64;
                        if !save_list(&store, &args[1], &l, exp, out) {
                            return;
                        }
                        resp::integer(out, n);
                    }
                    None => resp::integer(out, -1), // pivot not found
                }
            }
            b"LREM" => {
                // LREM key count element
                if nargs != 4 {
                    resp::error(out, &arity::message(b"lrem"));
                    return;
                }
                let count: i64 =
                    int_arg!(out, &args[2]);
                let (mut l, exp) = match load_list(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let mut removed = 0i64;
                if count >= 0 {
                    // head → tail; count == 0 removes every match
                    let mut i = 0;
                    while i < l.items.len() {
                        if l.items[i] == args[3] {
                            l.items.remove(i);
                            removed += 1;
                            if count != 0 && removed == count {
                                break;
                            }
                        } else {
                            i += 1;
                        }
                    }
                } else {
                    // tail → head, up to |count|
                    let lim = -count;
                    let mut i = l.items.len();
                    while i > 0 {
                        i -= 1;
                        if l.items[i] == args[3] {
                            l.items.remove(i);
                            removed += 1;
                            if removed == lim {
                                break;
                            }
                        }
                    }
                }
                if !save_list(&store, &args[1], &l, exp, out) {
                    return;
                }
                resp::integer(out, removed);
            }
            b"LPOS" => {
                // LPOS key element [RANK rank] [COUNT num]
                if nargs < 3 {
                    resp::error(out, &arity::message(b"lpos"));
                    return;
                }
                let mut rank: i64 = 1;
                let mut count: Option<i64> = None;
                let mut i = 3;
                while i + 1 < nargs {
                    match args[i].to_ascii_uppercase().as_slice() {
                        b"RANK" => {
                            rank = int_arg!(out, &args[i + 1]);
                        }
                        b"COUNT" => {
                            // redis validates COUNT as a non-negative number and
                            // reports the same text for malformed and negative.
                            count = Some(int_arg!(
                                out,
                                &args[i + 1],
                                "ERR COUNT can't be negative"
                            ));
                        }
                        _ => {}
                    }
                    i += 2;
                }
                if rank == 0 {
                    resp::error(out, "ERR RANK can't be zero");
                    return;
                }
                let (l, _) = match load_list(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                // Gather matching indices in the search direction.
                let mut hits: Vec<i64> = Vec::new();
                let n = l.items.len();
                let matches: Vec<usize> =
                    (0..n).filter(|&j| l.items[j] == args[2]).collect();
                let ordered: Vec<usize> = if rank > 0 {
                    matches.clone()
                } else {
                    matches.iter().rev().cloned().collect()
                };
                let skip = (rank.unsigned_abs() as usize).saturating_sub(1);
                for &m in ordered.iter().skip(skip) {
                    hits.push(m as i64);
                    if let Some(c) = count {
                        if c != 0 && hits.len() as i64 >= c {
                            break;
                        }
                    } else {
                        break; // no COUNT: first match only
                    }
                }
                match count {
                    None => match hits.first() {
                        Some(&p) => resp::integer(out, p),
                        None => resp::null(out, resp3),
                    },
                    Some(_) => {
                        resp::array_header(out, hits.len());
                        for p in hits {
                            resp::integer(out, p);
                        }
                    }
                }
            }
            b"LMOVE" | b"RPOPLPUSH" => {
                // RPOPLPUSH src dst == LMOVE src dst RIGHT LEFT
                let (from_left, to_left) = if cmd == b"RPOPLPUSH" {
                    if nargs != 3 {
                        resp::error(out, &arity::message(b"rpoplpush"));
                        return;
                    }
                    (false, true)
                } else {
                    if nargs != 5 {
                        resp::error(out, &arity::message(b"lmove"));
                        return;
                    }
                    let f = match args[3].to_ascii_uppercase().as_slice() {
                        b"LEFT" => true,
                        b"RIGHT" => false,
                        _ => {
                            resp::error(out, "ERR syntax error");
                            return;
                        }
                    };
                    let t = match args[4].to_ascii_uppercase().as_slice() {
                        b"LEFT" => true,
                        b"RIGHT" => false,
                        _ => {
                            resp::error(out, "ERR syntax error");
                            return;
                        }
                    };
                    (f, t)
                };
                let same = args[1] == args[2];
                if same {
                    let (mut l, exp) = match load_list(&store, &args[1], out) {
                        Some(x) => x,
                        None => return,
                    };
                    let val = if from_left { l.lpop() } else { l.rpop() };
                    match val {
                        None => {
                            resp::null(out, resp3);
                            return;
                        }
                        Some(v) => {
                            if to_left {
                                l.lpush(&v);
                            } else {
                                l.rpush(&v);
                            }
                            if !save_list(&store, &args[1], &l, exp, out) {
                                return;
                            }
                            resp::bulk(out, &v);
                        }
                    }
                } else {
                    // Validate both types before mutating either side.
                    let (mut src, sexp) = match load_list(&store, &args[1], out) {
                        Some(x) => x,
                        None => return,
                    };
                    let (mut dst, dexp) = match load_list(&store, &args[2], out) {
                        Some(x) => x,
                        None => return,
                    };
                    let val = if from_left { src.lpop() } else { src.rpop() };
                    match val {
                        None => {
                            resp::null(out, resp3);
                            return;
                        }
                        Some(v) => {
                            if to_left {
                                dst.lpush(&v);
                            } else {
                                dst.rpush(&v);
                            }
                            if !save_list(&store, &args[1], &src, sexp, out) {
                                return;
                            }
                            if !save_list(&store, &args[2], &dst, dexp, out) {
                                return;
                            }
                            resp::bulk(out, &v);
                        }
                    }
                }
                // Two-key write: stage both keys' final state (auto-stage only
                // covers args[1]).
                if persist_on {
                    for k in [&args[1], &args[2]] {
                        stages.push(match store.get_typed(k) {
                            Some((kind, exp, blob)) => (k.clone(), blob.to_vec(), exp, kind as u8),
                            None => (k.clone(), Vec::new(), DELETE_TOMBSTONE, b's'),
                        });
                    }
                }
            }
            // ---- aggregate gaps: sorted set ------------------------
            b"ZPOPMIN" | b"ZPOPMAX" => {
                // key [count]
                if nargs < 2 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let count_given = nargs >= 3;
                let count: usize = if count_given {
                    uint_arg!(out, &args[2], "ERR value is out of range, must be positive")
                } else {
                    1
                };
                let (mut z, exp) = match load_zset(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let sorted = z.sorted(); // ascending
                let take = count.min(sorted.len());
                let chosen: Vec<(Vec<u8>, f64)> = if cmd == b"ZPOPMIN" {
                    sorted[..take].to_vec()
                } else {
                    sorted[sorted.len() - take..].iter().rev().cloned().collect()
                };
                for (m, _) in &chosen {
                    z.remove(m);
                }
                if !save_zset(&store, &args[1], &z, exp, out) {
                    return;
                }
                // Valkey pairs the counted form under RESP3; the bare form stays flat.
                reply_scored(out, &chosen, resp3 && count_given, resp3);
            }
            b"ZRANDMEMBER" => {
                // ZRANDMEMBER key [count [WITHSCORES]]
                if nargs < 2 {
                    resp::error(out, &arity::message(b"zrandmember"));
                    return;
                }
                let (z, _) = match load_zset(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                if nargs < 3 {
                    if z.is_empty() {
                        resp::null(out, resp3);
                    } else {
                        let i = (rng_next(&mut rand_seed()) as usize) % z.len();
                        resp::bulk(out, &z.members[i].0);
                    }
                    return;
                }
                let count: i64 =
                    int_arg!(out, &args[2]);
                let withscores = nargs >= 4 && args[3].eq_ignore_ascii_case(b"WITHSCORES");
                if z.is_empty() || count == 0 {
                    resp::array_header(out, 0);
                    return;
                }
                let idx = pick_indices(z.len(), count, rand_seed());
                if withscores {
                    let picked: Vec<(Vec<u8>, f64)> =
                        idx.iter().map(|&i| z.members[i].clone()).collect();
                    reply_scored(out, &picked, resp3, resp3);
                } else {
                    resp::array_header(out, idx.len());
                    for i in idx {
                        resp::bulk(out, &z.members[i].0);
                    }
                }
            }
            // ---- sets ----------------------------------------------
            b"SADD" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"sadd"));
                    return;
                }
                let (mut s, exp) = match load_set(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let mut added = 0i64;
                for m in &args[2..] {
                    if s.add(m) {
                        added += 1;
                    }
                }
                if !save_set(&store, &args[1], &s, exp, out) {
                    return;
                }
                resp::integer(out, added);
            }
            b"SREM" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"srem"));
                    return;
                }
                let (mut s, exp) = match load_set(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let mut removed = 0i64;
                for m in &args[2..] {
                    if s.remove(m) {
                        removed += 1;
                    }
                }
                if !save_set(&store, &args[1], &s, exp, out) {
                    return;
                }
                resp::integer(out, removed);
            }
            b"SCARD" => {
                if nargs < 2 {
                    resp::error(out, &arity::message(b"scard"));
                    return;
                }
                let raw = match set_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::integer(out, raw.map(aggr::set_card).unwrap_or(0) as i64);
            }
            b"SISMEMBER" => {
                if nargs != 3 {
                    resp::error(out, &arity::message(b"sismember"));
                    return;
                }
                let raw = match set_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let hit = raw.map(|b| aggr::set_contains(b, &args[2])).unwrap_or(false);
                resp::integer(out, if hit { 1 } else { 0 });
            }
            b"SMISMEMBER" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"smismember"));
                    return;
                }
                let raw = match set_raw(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::array_header(out, nargs - 2);
                for m in &args[2..] {
                    let hit = raw.map(|b| aggr::set_contains(b, m)).unwrap_or(false);
                    resp::integer(out, if hit { 1 } else { 0 });
                }
            }
            b"SMEMBERS" => {
                if nargs != 2 {
                    resp::error(out, &arity::message(b"smembers"));
                    return;
                }
                let (s, _) = match load_set(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                resp::set_header(out, s.len(), resp3); // RESP3 set, RESP2 array
                for m in &s.members {
                    resp::bulk(out, m);
                }
            }
            b"SPOP" => {
                // SPOP key [count]
                if nargs < 2 {
                    resp::error(out, &arity::message(b"spop"));
                    return;
                }
                let (mut s, exp) = match load_set(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                if nargs < 3 {
                    if s.is_empty() {
                        resp::null(out, resp3);
                        return;
                    }
                    let i = (rng_next(&mut rand_seed()) as usize) % s.len();
                    let m = s.members.remove(i);
                    if !save_set(&store, &args[1], &s, exp, out) {
                        return;
                    }
                    resp::bulk(out, &m);
                    return;
                }
                let count: i64 = int_arg!(out, &args[2], "ERR value is out of range, must be positive");
                if count < 0 {
                    resp::error(out, "ERR value is out of range, must be positive");
                    return;
                }
                if s.is_empty() || count == 0 {
                    resp::array_header(out, 0);
                    return;
                }
                // distinct indices, removed high→low so earlier removes don't shift
                let mut idx = pick_indices(s.len(), count, rand_seed());
                idx.sort_unstable_by(|a, b| b.cmp(a));
                let mut popped: Vec<Vec<u8>> = Vec::with_capacity(idx.len());
                for i in idx {
                    popped.push(s.members.remove(i));
                }
                if !save_set(&store, &args[1], &s, exp, out) {
                    return;
                }
                resp::array_header(out, popped.len());
                for m in &popped {
                    resp::bulk(out, m);
                }
            }
            b"SRANDMEMBER" => {
                // SRANDMEMBER key [count]  (count < 0 allows repeats)
                if nargs < 2 {
                    resp::error(out, &arity::message(b"srandmember"));
                    return;
                }
                let (s, _) = match load_set(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                if nargs < 3 {
                    if s.is_empty() {
                        resp::null(out, resp3);
                    } else {
                        let i = (rng_next(&mut rand_seed()) as usize) % s.len();
                        resp::bulk(out, &s.members[i]);
                    }
                    return;
                }
                let count: i64 =
                    int_arg!(out, &args[2]);
                if s.is_empty() || count == 0 {
                    resp::array_header(out, 0);
                    return;
                }
                let idx = pick_indices(s.len(), count, rand_seed());
                resp::array_header(out, idx.len());
                for i in idx {
                    resp::bulk(out, &s.members[i]);
                }
            }
            b"SMOVE" => {
                // SMOVE source destination member
                if nargs != 4 {
                    resp::error(out, &arity::message(b"smove"));
                    return;
                }
                // Validate both types before mutating either side.
                let (mut src, sexp) = match load_set(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let (mut dst, dexp) = match load_set(&store, &args[2], out) {
                    Some(x) => x,
                    None => return,
                };
                if !src.remove(&args[3]) {
                    resp::integer(out, 0); // member not in source
                    return;
                }
                dst.add(&args[3]);
                if !save_set(&store, &args[1], &src, sexp, out) {
                    return;
                }
                if !save_set(&store, &args[2], &dst, dexp, out) {
                    return;
                }
                resp::integer(out, 1);
                if persist_on {
                    for k in [&args[1], &args[2]] {
                        stages.push(match store.get_typed(k) {
                            Some((kind, exp, blob)) => (k.clone(), blob.to_vec(), exp, kind as u8),
                            None => (k.clone(), Vec::new(), DELETE_TOMBSTONE, b's'),
                        });
                    }
                }
            }
            b"SUNION" | b"SINTER" | b"SDIFF" => {
                if nargs < 2 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let mut sets: Vec<aggr::Set> = Vec::with_capacity(nargs - 1);
                for k in &args[1..] {
                    match load_set(&store, k, out) {
                        Some((s, _)) => sets.push(s),
                        None => return,
                    }
                }
                let result = set_combine(&cmd, &sets);
                resp::set_header(out, result.len(), resp3); // RESP3 set, RESP2 array
                for m in &result {
                    resp::bulk(out, m);
                }
            }
            b"SUNIONSTORE" | b"SINTERSTORE" | b"SDIFFSTORE" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let mut sets: Vec<aggr::Set> = Vec::with_capacity(nargs - 2);
                for k in &args[2..] {
                    match load_set(&store, k, out) {
                        Some((s, _)) => sets.push(s),
                        None => return,
                    }
                }
                let result = set_combine(&cmd, &sets);
                // Store at the destination, dropping any prior value/TTL (Redis
                // clears the destination's TTL on *STORE). Auto-stage persists it.
                let mut ns = aggr::Set::new();
                for m in &result {
                    ns.add(m);
                }
                if ns.is_empty() {
                    store.del(&args[1]);
                } else {
                    if !wrote(out, store.set_typed(&args[1], &ns.encode(), 0, KIND_SET)) {
                        return;
                    }
                }
                resp::integer(out, ns.len() as i64);
            }
            // ---- container scans -----------------------------------
            // Each aggregate is one decoded blob, so a single call returns the
            // whole (optionally MATCH-filtered) collection with next cursor "0",
            // which is a valid Redis SCAN result. COUNT is a hint and ignored.
            b"HSCAN" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"hscan"));
                    return;
                }
                let (pattern, novalues) = scan_opts(args, 3, true);
                let (h, _) = match load_hash(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let items: Vec<&(Vec<u8>, Vec<u8>)> = h
                    .entries
                    .iter()
                    .filter(|(f, _)| pattern.as_ref().map_or(true, |p| glob_match(p, f)))
                    .collect();
                resp::array_header(out, 2);
                resp::bulk(out, b"0");
                resp::array_header(out, items.len() * if novalues { 1 } else { 2 });
                for (f, v) in items {
                    resp::bulk(out, f);
                    if !novalues {
                        resp::bulk(out, v);
                    }
                }
            }
            b"SSCAN" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"sscan"));
                    return;
                }
                let (pattern, _) = scan_opts(args, 3, false);
                let (s, _) = match load_set(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let items: Vec<&Vec<u8>> = s
                    .members
                    .iter()
                    .filter(|m| pattern.as_ref().map_or(true, |p| glob_match(p, m)))
                    .collect();
                resp::array_header(out, 2);
                resp::bulk(out, b"0");
                resp::array_header(out, items.len());
                for m in items {
                    resp::bulk(out, m);
                }
            }
            b"ZSCAN" => {
                if nargs < 3 {
                    resp::error(out, &arity::message(b"zscan"));
                    return;
                }
                let (pattern, _) = scan_opts(args, 3, false);
                let (z, _) = match load_zset(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let items: Vec<&(Vec<u8>, f64)> = z
                    .members
                    .iter()
                    .filter(|(m, _)| pattern.as_ref().map_or(true, |p| glob_match(p, m)))
                    .collect();
                resp::array_header(out, 2);
                resp::bulk(out, b"0");
                resp::array_header(out, items.len() * 2);
                for (m, s) in items {
                    resp::bulk(out, m);
                    resp::bulk(out, aggr::fmt_score(*s).as_bytes());
                }
            }
            // ---- sorted-set set operations -------------------------
            b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE" | b"ZUNION" | b"ZINTER"
            | b"ZDIFF" => {
                let store_variant = cmd.ends_with(b"STORE");
                let numkeys_pos = if store_variant { 2 } else { 1 };
                let numkeys: usize = match args.get(numkeys_pos) {
                    Some(a) => uint_arg!(out, a),
                    None => 0,
                };
                let first_key = numkeys_pos + 1;
                if numkeys == 0 || first_key + numkeys > nargs {
                    resp::error(out, "ERR at least 1 input key is needed");
                    return;
                }
                // Parse the trailing [WEIGHTS …] [AGGREGATE …] [WITHSCORES].
                let mut weights = vec![1.0f64; numkeys];
                let mut agg = Agg::Sum;
                let mut withscores = false;
                let mut i = first_key + numkeys;
                while i < nargs {
                    match args[i].to_ascii_uppercase().as_slice() {
                        b"WEIGHTS" if i + numkeys < nargs => {
                            for j in 0..numkeys {
                                weights[j] =
                                    aggr::parse_score(&args[i + 1 + j]).unwrap_or(1.0);
                            }
                            i += 1 + numkeys;
                        }
                        b"AGGREGATE" if i + 1 < nargs => {
                            agg = match args[i + 1].to_ascii_uppercase().as_slice() {
                                b"MIN" => Agg::Min,
                                b"MAX" => Agg::Max,
                                _ => Agg::Sum,
                            };
                            i += 2;
                        }
                        b"WITHSCORES" => {
                            withscores = true;
                            i += 1;
                        }
                        _ => i += 1,
                    }
                }
                let op: &[u8] = if cmd.starts_with(b"ZUNION") {
                    b"UNION"
                } else if cmd.starts_with(b"ZINTER") {
                    b"INTER"
                } else {
                    b"DIFF"
                };
                let mut sets: Vec<(aggr::ZSet, f64)> = Vec::with_capacity(numkeys);
                for (idx, k) in args[first_key..first_key + numkeys].iter().enumerate() {
                    match load_zset(&store, k, out) {
                        Some((z, _)) => sets.push((z, weights[idx])),
                        None => return,
                    }
                }
                let result = zset_setop(op, &sets, agg);
                if store_variant {
                    let mut z = aggr::ZSet::new();
                    for (m, s) in &result {
                        z.add(m, *s);
                    }
                    if z.is_empty() {
                        store.del(&args[1]);
                    } else {
                        if !wrote(out, store.set_typed(&args[1], &z.encode(), 0, KIND_ZSET)) {
                            return;
                        }
                    }
                    resp::integer(out, result.len() as i64);
                } else if withscores {
                    reply_scored(out, &result, resp3, resp3);
                } else {
                    resp::array_header(out, result.len());
                    for (m, _) in &result {
                        resp::bulk(out, m);
                    }
                }
            }
            b"ZMPOP" => {
                // ZMPOP numkeys key [key ...] MIN|MAX [COUNT n]
                let numkeys: usize = match args.get(1) {
                    Some(a) => uint_arg!(out, a, "ERR numkeys should be greater than 0"),
                    None => 0,
                };
                let first_key = 2;
                let dir_pos = first_key + numkeys;
                if numkeys == 0 || dir_pos >= nargs {
                    resp::error(out, "ERR syntax error");
                    return;
                }
                let from_min = match args[dir_pos].to_ascii_uppercase().as_slice() {
                    b"MIN" => true,
                    b"MAX" => false,
                    _ => {
                        resp::error(out, "ERR syntax error");
                        return;
                    }
                };
                let mut count = 1usize;
                if dir_pos + 2 < nargs && args[dir_pos + 1].eq_ignore_ascii_case(b"COUNT") {
                    count = resp::arg_uint(&args[dir_pos + 2])
                        .unwrap_or(1);
                }
                // Pop from the first non-empty key.
                for k in &args[first_key..first_key + numkeys] {
                    let (mut z, exp) = match load_zset(&store, k, out) {
                        Some(x) => x,
                        None => return,
                    };
                    if z.is_empty() {
                        continue;
                    }
                    let sorted = z.sorted();
                    let take = count.min(sorted.len());
                    let chosen: Vec<(Vec<u8>, f64)> = if from_min {
                        sorted[..take].to_vec()
                    } else {
                        sorted[sorted.len() - take..].iter().rev().cloned().collect()
                    };
                    for (m, _) in &chosen {
                        z.remove(m);
                    }
                    if !save_zset(&store, k, &z, exp, out) {
                        return;
                    }
                    resp::array_header(out, 2);
                    resp::bulk(out, k);
                    resp::array_header(out, chosen.len());
                    for (m, s) in &chosen {
                        resp::array_header(out, 2);
                        resp::bulk(out, m);
                        resp::double(out, &aggr::fmt_score(*s), resp3);
                    }
                    if persist_on {
                        stages.push(match store.get_typed(k) {
                            Some((kind, e, blob)) => (k.clone(), blob.to_vec(), e, kind as u8),
                            None => (k.clone(), Vec::new(), DELETE_TOMBSTONE, b's'),
                        });
                    }
                    return;
                }
                resp::null(out, resp3); // all input sets empty
            }
            b"ZLEXCOUNT" => {
                if nargs != 4 {
                    resp::error(out, &arity::message(b"zlexcount"));
                    return;
                }
                let (lo, hi) = match (parse_lex(&args[2]), parse_lex(&args[3])) {
                    (Some(a), Some(b)) => (a, b),
                    _ => {
                        resp::error(out, "ERR min or max not valid string range item");
                        return;
                    }
                };
                let (z, _) = match load_zset(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let n = z
                    .members
                    .iter()
                    .filter(|(m, _)| lex_ge(m, &lo) && lex_le(m, &hi))
                    .count();
                resp::integer(out, n as i64);
            }
            b"ZRANGEBYLEX" | b"ZREVRANGEBYLEX" => {
                if nargs < 4 {
                    resp::error(out, &arity::message(&cmd));
                    return;
                }
                let rev = cmd == b"ZREVRANGEBYLEX";
                // REV takes (max min); normalise to (lo, hi) ascending.
                let (lob, hib) = if rev { (&args[3], &args[2]) } else { (&args[2], &args[3]) };
                let (lo, hi) = match (parse_lex(lob), parse_lex(hib)) {
                    (Some(a), Some(b)) => (a, b),
                    _ => {
                        resp::error(out, "ERR min or max not valid string range item");
                        return;
                    }
                };
                // Signed: redis accepts `LIMIT -1 1` and answers with nothing.
                let mut offset = 0i64;
                let mut count: Option<usize> = None;
                for w in 4..nargs {
                    if args[w].eq_ignore_ascii_case(b"LIMIT") && w + 2 < nargs {
                        offset = int_arg!(out, &args[w + 1]);
                        let c: i64 = int_arg!(out, &args[w + 2]);
                        count = if c < 0 { None } else { Some(c as usize) };
                    }
                }
                let (z, _) = match load_zset(&store, &args[1], out) {
                    Some(x) => x,
                    None => return,
                };
                let mut ms: Vec<Vec<u8>> = z
                    .members
                    .iter()
                    .filter(|(m, _)| lex_ge(m, &lo) && lex_le(m, &hi))
                    .map(|(m, _)| m.clone())
                    .collect();
                ms.sort();
                if rev {
                    ms.reverse();
                }
                let ms: Vec<Vec<u8>> =
                    if offset < 0 { Vec::new() } else {
                        ms.into_iter().skip(offset as usize).take(count.unwrap_or(usize::MAX)).collect()
                    };
                resp::array_header(out, ms.len());
                for m in &ms {
                    resp::bulk(out, m);
                }
            }
            b"ZRANGESTORE" => {
                // ZRANGESTORE dst src min max [BYSCORE|BYLEX] [REV] [LIMIT off cnt]
                if nargs < 5 {
                    resp::error(out, &arity::message(b"zrangestore"));
                    return;
                }
                let byscore = args[5..].iter().any(|a| a.eq_ignore_ascii_case(b"BYSCORE"));
                let bylex = args[5..].iter().any(|a| a.eq_ignore_ascii_case(b"BYLEX"));
                let rev = args[5..].iter().any(|a| a.eq_ignore_ascii_case(b"REV"));
                // Signed: redis accepts `LIMIT -1 1` and answers with nothing.
                let mut offset = 0i64;
                let mut limit: Option<usize> = None;
                for w in 5..nargs {
                    if args[w].eq_ignore_ascii_case(b"LIMIT") && w + 2 < nargs {
                        offset = int_arg!(out, &args[w + 1]);
                        let c: i64 = int_arg!(out, &args[w + 2]);
                        limit = if c < 0 { None } else { Some(c as usize) };
                    }
                }
                let (z, _) = match load_zset(&store, &args[2], out) {
                    Some(x) => x,
                    None => return,
                };
                // Build the selected (member, score) items per range mode.
                let mut items: Vec<(Vec<u8>, f64)> = if bylex {
                    let (lob, hib) = if rev { (&args[4], &args[3]) } else { (&args[3], &args[4]) };
                    match (parse_lex(lob), parse_lex(hib)) {
                        (Some(lo), Some(hi)) => {
                            let mut v: Vec<(Vec<u8>, f64)> = z
                                .members
                                .iter()
                                .filter(|(m, _)| lex_ge(m, &lo) && lex_le(m, &hi))
                                .map(|(m, s)| (m.clone(), *s))
                                .collect();
                            v.sort_by(|a, b| a.0.cmp(&b.0));
                            v
                        }
                        _ => {
                            resp::error(out, "ERR min or max not valid string range item");
                            return;
                        }
                    }
                } else if byscore {
                    let (minb, maxb) = if rev { (&args[4], &args[3]) } else { (&args[3], &args[4]) };
                    match (aggr::ScoreBound::parse(minb), aggr::ScoreBound::parse(maxb)) {
                        (Some(min), Some(max)) => z.by_score(&min, &max),
                        _ => {
                            resp::error(out, "ERR min or max is not a float");
                            return;
                        }
                    }
                } else {
                    // by rank (index)
                    let start: i64 = int_arg!(out, &args[3]);
                    let stop: i64 = int_arg!(out, &args[4]);
                    let sorted = z.sorted();
                    let (l, h) = aggr::rank_bounds(sorted.len(), start, stop);
                    sorted[l..h].to_vec()
                };
                if rev && !bylex {
                    items.reverse();
                }
                if bylex || byscore {
                    items = if offset < 0 { Vec::new() } else {
                        items.into_iter().skip(offset as usize).take(limit.unwrap_or(usize::MAX)).collect()
                    };
                }
                // Store at the destination (clears its prior value/TTL).
                let mut nz = aggr::ZSet::new();
                for (m, s) in &items {
                    nz.add(m, *s);
                }
                let n = nz.len();
                if nz.is_empty() {
                    store.del(&args[1]);
                } else {
                    if !wrote(out, store.set_typed(&args[1], &nz.encode(), 0, KIND_ZSET)) {
                        return;
                    }
                }
                resp::integer(out, n as i64);
                if persist_on {
                    stages.push(match store.get_typed(&args[1]) {
                        Some((kind, e, blob)) => (args[1].clone(), blob.to_vec(), e, kind as u8),
                        None => (args[1].clone(), Vec::new(), DELETE_TOMBSTONE, b's'),
                    });
                }
            }
            b"SINTERCARD" => {
                // SINTERCARD numkeys key [key ...] [LIMIT n]
                let numkeys: usize = match args.get(1) {
                    Some(a) => uint_arg!(out, a, "ERR numkeys should be greater than 0"),
                    None => 0,
                };
                let first_key = 2;
                if numkeys == 0 || first_key + numkeys > nargs {
                    resp::error(out, "ERR numkeys should be greater than 0");
                    return;
                }
                let mut limit = usize::MAX;
                let opt_pos = first_key + numkeys;
                if opt_pos + 1 < nargs && args[opt_pos].eq_ignore_ascii_case(b"LIMIT") {
                    let l: i64 = int_arg!(out, &args[opt_pos + 1], "ERR LIMIT can't be negative");
                    if l < 0 {
                        resp::error(out, "ERR LIMIT can't be negative");
                        return;
                    }
                    if l > 0 {
                        limit = l as usize;
                    }
                }
                let mut sets: Vec<aggr::Set> = Vec::with_capacity(numkeys);
                for k in &args[first_key..first_key + numkeys] {
                    match load_set(&store, k, out) {
                        Some((s, _)) => sets.push(s),
                        None => return,
                    }
                }
                // Count members present in every set, stopping early at LIMIT.
                let mut count = 0usize;
                'outer: for m in &sets[0].members {
                    for other in &sets[1..] {
                        if !other.contains(m) {
                            continue 'outer;
                        }
                    }
                    count += 1;
                    if count >= limit {
                        break;
                    }
                }
                resp::integer(out, count as i64);
            }
            c if c.starts_with(b"BF.") || c.starts_with(b"CF.") => {
                prob::dispatch(&store, c, args, out, resp3, max_bulk)
            }
            other => resp::error(
                out,
                &format!("ERR unknown command '{}'", String::from_utf8_lossy(other)),
            ),
        }

        // durable aggregates: a mutation of a hash/list/zset persists
        // its whole (kind-tagged) blob from the final store state (or a tombstone
        // if the key was emptied/deleted), so it recovers as the right type.
        if persist_on && stages.is_empty() && is_aggregate_write(&cmd) && nargs >= 2 {
            stages.push(match store.get_typed(&args[1]) {
                Some((kind, exp, blob)) => match (blob.len() > INLINE_MAX
                    && exp != DELETE_TOMBSTONE)
                    .then(|| store.version_of(&args[1]))
                    .flatten()
                {
                    Some(version) => (
                        args[1].clone(),
                        version.to_le_bytes().to_vec(),
                        exp,
                        kind as u8 | ring::KIND_REF,
                    ),
                    None => (args[1].clone(), blob.to_vec(), exp, kind as u8),
                },
                None => (args[1].clone(), Vec::new(), DELETE_TOMBSTONE, b's'),
            });
        }

        // Resolve each staged write's tier before touching the rings (#164).
        // Done here rather than inside the loop because the policy borrow
        // cannot be held across `shard_push`, which takes `self.shares`
        // mutably -- and done at all because a key the policy calls ephemeral
        // must not reach a ring even when a sibling key in the same command
        // does.
        let plan: Vec<(PendingWrite, bool)> = match &self.durability {
            Some(pol) => stages
                .into_iter()
                .filter(|(k, _, _, _)| pol.persists(k))
                .map(|w| {
                    let hold = sync_ack && pol.holds_reply(&w.0);
                    (w, hold)
                })
                .collect(),
            None => stages.into_iter().map(|w| (w, sync_ack)).collect(),
        };

        // Whether the record that could not be queued was one whose reply we
        // were holding. Only that case can break a durability promise; a
        // `relaxed` write is already acked and has nothing to take back.
        let mut queue_failed = false;
        for ((k, v, e, kind), hold) in plan {
            // sharded so a given key always lands on the same ring/persist worker,
            // which means no cross-worker key conflicts on ON CONFLICT.
            //
            // Large values are staged by reference: the record carries the
            // entry's version instead of the value, and the persistence worker
            // reads the bytes straight out of the shared segment. That removes
            // the second copy of the value and stops ring capacity from
            // bounding how large a value may be. `stage_by_ref` also records
            // the sequence on the entry so eviction cannot drop it before the
            // worker has committed it.
            let staged = match (kind & ring::KIND_REF != 0
                || (v.len() > INLINE_MAX && e != DELETE_TOMBSTONE))
                .then(|| store.version_of(&k))
                .flatten()
            {
                Some(version) => {
                    let r = shard_push(
                        &self.producers,
                        &mut self.shares,
                        who,
                        &k,
                        &version.to_le_bytes(),
                        e,
                        kind | ring::KIND_REF,
                    );
                    // Marked after the push so the sequence is known. Safe to
                    // do in this order: eviction runs on this same thread, so
                    // nothing can drop the entry in between.
                    if let Some((_, seq)) = r {
                        store.set_staged_seq(&k, seq);
                    }
                    r
                }
                // Small value, a tombstone, or a key that vanished under us:
                // copy it into the ring as before.
                None => shard_push(&self.producers, &mut self.shares, who, &k, &v, e, kind),
            };
            match staged {
                Some(sa) => {
                    if hold {
                        acks.push(sa)
                    }
                }
                None => {
                    queue_failed = hold;
                    break;
                }
            }
        }
        if queue_failed {
            // A sync-ack tier promises that a successful reply means the write
            // reached supacache.kv. The record could not even be queued, so the
            // promise cannot be kept: replace the reply already written with an
            // error instead of flushing a +OK for a write that is not durable.
            //
            // The shared-memory mutation has already been applied and is NOT
            // rolled back: undoing it is not generally possible (INCR, LPUSH and
            // the aggregate commands are not invertible from here). So the value
            // may be readable until the next restart while never becoming
            // durable. The error says exactly that, and it is the honest report
            // of an ambiguous outcome rather than a false success.
            let c = self.conns.get_mut(&fd).unwrap();
            c.wbuf.truncate(reply_start);
            resp::error(
                &mut c.wbuf,
                "ERR persistence backlog full: write applied in memory but NOT durable",
            );
            // Deliberately not clearing `c.ack`: any entry there belongs to an
            // EARLIER command in this pipeline whose reply is still held, and
            // dropping it would flush that reply before its record committed.
            // This command simply contributes no wait: its reply is an error,
            // which promises nothing, and `wbuf` still keeps it behind the
            // replies of the commands before it.
        } else if sync_ack && !acks.is_empty() {
            // Durable tier: hold this command's reply until its record(s) commit,
            // alongside whatever earlier commands in the pipeline are waiting on.
            Self::merge_acks(&mut self.conns.get_mut(&fd).unwrap().ack, acks);
        }

        // ---- server-assisted client-side caching (CLIENT TRACKING) ----
        // A write invalidates every tracker of the keys it touched; a read from a
        // tracking connection records the keys it just read so a later write to
        // them fires an invalidation. FLUSH invalidates the whole keyspace.
        if matches!(cmd.as_slice(), b"FLUSHALL" | b"FLUSHDB") {
            self.invalidate_all(fd);
            self.broadcast_invalidation(None);
        } else if !key_idxs.is_empty() {
            if is_write_cmd(&cmd) {
                for &i in &key_idxs {
                    if let Some(k) = args.get(i) {
                        self.invalidate_key(k, fd);
                        self.broadcast_invalidation(Some(k));
                    }
                }
            } else if self.should_record_reads(fd) {
                // Default / OPTIN / OPTOUT register each read key; BCAST does not
                // (its invalidations come from prefix matching at write time).
                for &i in &key_idxs {
                    if let Some(k) = args.get(i) {
                        self.tracked.entry(k.to_vec()).or_default().insert(fd);
                    }
                }
            }
        }
        // CLIENT CACHING is a one-shot flag for the command that follows it; this
        // command has now consumed it (CLIENT itself never reaches here).
        if let Some(c) = self.conns.get_mut(&fd) {
            c.track.caching = None;
        }
    }

    /// MULTI: open a transaction, and subsequent commands queue until EXEC/DISCARD.
    fn handle_multi(&mut self, fd: RawFd) {
        let c = self.conns.get_mut(&fd).unwrap();
        if c.in_multi {
            resp::error(&mut c.wbuf, "ERR MULTI calls can not be nested");
            return;
        }
        c.in_multi = true;
        c.queued.clear();
        resp::simple(&mut c.wbuf, "OK");
    }

    /// DISCARD: abandon a transaction and drop any WATCHes.
    fn handle_discard(&mut self, fd: RawFd) {
        let c = self.conns.get_mut(&fd).unwrap();
        if !c.in_multi {
            resp::error(&mut c.wbuf, "ERR DISCARD without MULTI");
            return;
        }
        c.end_transaction();
        resp::simple(&mut c.wbuf, "OK");
    }

    /// Refuse a command for its argument count, as Valkey does. Inside MULTI the
    /// refusal is answered at once rather than queued, and it dooms the
    /// transaction: EXEC then discards everything with EXECABORT. A refused EXEC
    /// is itself answered through that abort path, and ends the transaction.
    fn refuse_arity(&mut self, fd: RawFd, cmd: &[u8], msg: &str) {
        let Some(c) = self.conns.get_mut(&fd) else { return };
        if cmd == b"EXEC" {
            c.end_transaction();
            let why = msg.strip_prefix("ERR ").unwrap_or(msg);
            resp::error(&mut c.wbuf, &format!("EXECABORT Transaction discarded because of: {why}"));
            return;
        }
        if c.in_multi {
            c.multi_failed = true;
        }
        resp::error(&mut c.wbuf, msg);
    }

    /// WATCH key [key …]: snapshot each (tenant-scoped) key's version so EXEC
    /// can abort if it changed. Not allowed once inside MULTI.
    fn handle_watch(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        if args.len() < 2 {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, &arity::message(b"watch"));
            return;
        }
        if self.conns.get(&fd).map(|c| c.in_multi).unwrap_or(false) {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, "ERR WATCH inside MULTI is not allowed");
            return;
        }
        for k in &args[1..] {
            let scoped = self.scope_name(fd, k);
            let v = self.store.version(&scoped);
            self.conns.get_mut(&fd).unwrap().watch.push((scoped, v));
        }
        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
        resp::simple(out, "OK");
    }

    /// EXEC: run the queued commands atomically (nothing else runs on this
    /// single-threaded worker in between), unless a WATCHed key changed, in which
    /// case the whole transaction aborts with a null array.
    fn handle_exec(&mut self, fd: RawFd) {
        if !self.conns.get(&fd).map(|c| c.in_multi).unwrap_or(false) {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, "ERR EXEC without MULTI");
            return;
        }
        let (queued, watch, failed) = {
            let c = self.conns.get_mut(&fd).unwrap();
            let taken = (std::mem::take(&mut c.queued), std::mem::take(&mut c.watch), c.multi_failed);
            c.end_transaction();
            taken
        };
        // A command refused while queueing dooms the transaction, and Valkey
        // reports that ahead of any WATCH abort.
        if failed {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, "EXECABORT Transaction discarded because of previous errors.");
            return;
        }
        // Abort if any WATCHed key's version no longer matches its snapshot.
        let aborted = watch.iter().any(|(k, snap)| self.store.version(k) != *snap);
        if aborted {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::nil_array(out);
            return;
        }
        // The array header, then each queued command's reply appended in order;
        // re-dispatching applies auth/tenant scoping at execution time.
        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
        resp::array_header(out, queued.len());
        for cmd_args in queued {
            self.dispatch(fd, &cmd_args);
        }
    }

    /// Whether this worker requires AUTH: a credential is loaded, or
    /// `pg_keyspace.require_auth` is on with none loaded yet (fail closed).
    fn auth_in_force(&self) -> bool {
        self.auth.is_some() || self.require_auth
    }

    /// Whether `fd` has logged in.
    fn conn_authed(&self, fd: RawFd) -> bool {
        self.conns.get(&fd).is_some_and(|c| c.authed)
    }

    /// Check a username and secret against the loaded credentials. One check
    /// for AUTH and for HELLO's inline AUTH, so the two cannot disagree.
    fn check_login(&self, user: &[u8], pass: &[u8]) -> LoginCheck {
        let cfg = match &self.auth {
            Some(cfg) => cfg,
            // require_auth with no credential loaded: no secret can match.
            None if self.require_auth => return LoginCheck::Refused,
            None => return LoginCheck::Open,
        };
        let user = String::from_utf8_lossy(user);
        match cfg.creds.get(user.as_ref()) {
            Some(c) if c.verify(pass) => LoginCheck::Granted(Login {
                user: user.into_owned(),
                role: c.role.clone(),
                tenant: c.tenant.clone(),
                exempt: cfg.exempt.contains(&c.role),
            }),
            _ => LoginCheck::Refused,
        }
    }

    /// Mark `fd` logged in as `login`'s role and tenant.
    fn log_in(&mut self, fd: RawFd, login: Login) {
        // Exempt roles are unscoped, so they have no tenant to charge ring
        // bytes to and are not policed -- the same carve-out the key prefix
        // already makes for them.
        let id = if login.exempt || login.tenant.is_empty() {
            0
        } else {
            share::tenant_id(&login.tenant)
        };
        if id != 0 {
            self.tenant_names.insert(id, login.tenant.clone());
        }
        if let Some(c) = self.conns.get_mut(&fd) {
            c.authed = true;
            c.role = login.role;
            c.tenant = login.tenant;
            c.tenant_id = id;
            c.exempt = login.exempt;
            c.user = Some(login.user);
        }
    }

    /// RESP `AUTH [user] pass`. Arity has been checked, so the secret is there.
    fn handle_auth(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        let (user, pass): (&[u8], &[u8]) = if args.len() >= 3 {
            (&args[1], &args[2])
        } else {
            (DEFAULT_USER.as_bytes(), &args[1])
        };
        let granted = match self.check_login(user, pass) {
            LoginCheck::Refused => false,
            LoginCheck::Granted(login) => {
                self.log_in(fd, login);
                true
            }
            LoginCheck::Open => true,
        };
        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
        if granted {
            resp::simple(out, "OK");
        } else {
            resp::error(out, WRONGPASS);
        }
    }

    /// HELLO [protover [AUTH user pass] [SETNAME name]]: negotiate the protocol
    /// and reply with the server handshake map. `HELLO 3` switches the connection
    /// to RESP3 (typed replies + push-framed pub/sub); `HELLO 2` (or none) is
    /// RESP2. An optional inline AUTH is applied before the reply.
    fn handle_hello(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        let mut proto: i64 = if self.conns.get(&fd).map(|c| c.resp3).unwrap_or(false) {
            3
        } else {
            2
        };
        let mut i = 1;
        if args.len() >= 2 {
            match resp::arg_int(&args[1]) {
                None => {
                    let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                    resp::error(out, "ERR Protocol version is not an integer or out of range");
                    return;
                }
                Some(p) if p == 2 || p == 3 => {
                    proto = p;
                    i = 2;
                }
                _ => {
                    let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                    resp::error(
                        out,
                        "NOPROTO unsupported protocol version",
                    );
                    return;
                }
            }
        }
        // Optional AUTH / SETNAME arguments after the version.
        while i < args.len() {
            match args[i].to_ascii_uppercase().as_slice() {
                b"AUTH" if i + 2 < args.len() => {
                    match self.check_login(&args[i + 1], &args[i + 2]) {
                        LoginCheck::Refused => {
                            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                            resp::error(out, WRONGPASS);
                            return;
                        }
                        LoginCheck::Granted(login) => self.log_in(fd, login),
                        LoginCheck::Open => {} // no auth configured: HELLO AUTH is a no-op OK
                    }
                    i += 3;
                }
                b"SETNAME" if i + 1 < args.len() => i += 2, // client name: accepted, unused
                _ => {
                    let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                    resp::error(out, "ERR syntax error in HELLO");
                    return;
                }
            }
        }
        // Redis answers a HELLO from a client that is still not logged in with
        // its own NOAUTH, and leaves the protocol alone: the handshake map is
        // not something to hand out before authentication.
        if self.auth_in_force() && !self.conn_authed(fd) {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, HELLO_NOAUTH);
            return;
        }
        let c = self.conns.get_mut(&fd).unwrap();
        let resp3 = proto == 3;
        c.resp3 = resp3;
        let client_id = c.id;
        let out = &mut c.wbuf;
        resp::map_header(out, 7, resp3);
        resp::bulk(out, b"server");
        resp::bulk(out, b"redis");
        resp::bulk(out, b"version");
        resp::bulk(out, b"7.4.0");
        resp::bulk(out, b"proto");
        resp::integer(out, proto);
        resp::bulk(out, b"id");
        resp::integer(out, client_id as i64);
        resp::bulk(out, b"mode");
        resp::bulk(out, b"standalone");
        resp::bulk(out, b"role");
        resp::bulk(out, b"master");
        resp::bulk(out, b"modules");
        resp::array_header(out, 0);
    }

    /// `RESET`: return the connection to the state it had when it was opened,
    /// and reply `+RESET`.
    ///
    /// This used to reply `+OK` and do nothing, which was worse than not
    /// implementing it. `RESET` is on the short allowlist of commands accepted
    /// in RESP2 subscribe mode precisely because it is the documented way OUT of
    /// subscribe mode -- so a client that sent it got an affirmative reply and
    /// stayed exactly where it was, with no way to tell.
    ///
    /// Each clause below is measured against redis 7.0.15 rather than recalled;
    /// the protocol downgrade in particular is easy to assume away.
    fn handle_reset(&mut self, fd: RawFd) {
        // Subscribe mode, in all three namespaces, Bus routes included.
        self.unsubscribe_all(fd);
        // Client-side caching. Same teardown CLIENT TRACKING OFF does, including
        // the bus tracker count -- a RESET that left the count up would keep
        // every writer paying for invalidation checks with nobody listening.
        let was_tracking = self.conns.get(&fd).map(|c| c.track.on).unwrap_or(false);
        self.bcast_subs.remove(&fd);
        if !self.tracked.is_empty() {
            self.untrack_fd(fd);
        }
        if was_tracking {
            if let Some(bus) = &self.bus {
                bus.tracker_remove();
            }
        }
        // Whether this worker requires AUTH at all. Redis deauthenticates on
        // RESET only where a password is configured; with no auth there is no
        // authenticated state to drop, and clearing `authed` would lock out a
        // no-auth connection that had done nothing wrong.
        let requires_auth = self.auth_in_force();
        let c = match self.conns.get_mut(&fd) {
            Some(c) => c,
            None => return,
        };
        c.end_transaction();
        c.track = Tracking::default();
        c.name.clear();
        // Back to RESP2: RESET undoes HELLO 3, so a client that resets and then
        // reads a miss must get $-1 and not _.
        c.resp3 = false;
        if requires_auth {
            c.authed = false;
            c.role.clear();
            c.tenant.clear();
            c.tenant_id = 0;
            c.exempt = false;
            c.user = None;
        }
        resp::simple(&mut c.wbuf, "RESET");
    }

    /// CLIENT subcommands. TRACKING ON/OFF drives server-assisted client-side
    /// caching and KILL closes connections; the rest are in `handle_client_more`,
    /// each answering for itself.
    fn handle_client(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        match args.get(1).map(|a| a.to_ascii_uppercase()).as_deref() {
            Some(b"ID") => {
                let c = self.conns.get_mut(&fd).unwrap();
                resp::integer(&mut c.wbuf, c.id as i64);
            }
            Some(b"KILL") => self.handle_client_kill(fd, &args[2..]),
            Some(b"GETNAME") => {
                let c = self.conns.get_mut(&fd).unwrap();
                // Unset is a NULL, not an empty string. This replied with an
                // empty bulk in both protocols, so a client could not tell an
                // unnamed connection from one named "".
                if c.name.is_empty() {
                    let resp3 = c.resp3;
                    resp::null(&mut c.wbuf, resp3);
                } else {
                    let name = std::mem::take(&mut c.name);
                    resp::bulk(&mut c.wbuf, &name);
                    c.name = name;
                }
            }
            Some(b"SETNAME") => {
                let Some(name) = args.get(2) else {
                    let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                    resp::error(out, &arity::message(b"client|setname"));
                    return;
                };
                // Redis's own rule: printable ASCII excluding space, so the name
                // stays one field in CLIENT LIST output. An empty name is legal
                // and means "unset".
                if !one_client_field(&name) {
                    let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                    resp::error(
                        out,
                        "ERR Client names cannot contain spaces, newlines or special characters.",
                    );
                    return;
                }
                let c = self.conns.get_mut(&fd).unwrap();
                c.name = name.clone();
                resp::simple(&mut c.wbuf, "OK");
            }
            Some(b"TRACKING") => self.handle_tracking(fd, args),
            Some(b"CACHING") => {
                // One-shot opt for the next command; only valid under OPTIN/OPTOUT.
                let yes = match args.get(2).map(|a| a.to_ascii_uppercase()).as_deref() {
                    Some(b"YES") => true,
                    Some(b"NO") => false,
                    _ => {
                        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                        resp::error(out, "ERR syntax error");
                        return;
                    }
                };
                let c = self.conns.get_mut(&fd).unwrap();
                if !c.track.on || (!c.track.optin && !c.track.optout) {
                    resp::error(
                        &mut c.wbuf,
                        "ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled",
                    );
                    return;
                }
                // YES is meaningful under OPTIN, NO under OPTOUT; store either as
                // the one-shot flag the next read consults.
                c.track.caching = Some(yes);
                resp::simple(&mut c.wbuf, "OK");
            }
            _ => self.handle_client_more(fd, args),
        }
    }

    /// The CLIENT subcommands beyond the ones a connection needs to run, each
    /// answering for itself. They used to share a catch-all that said OK to
    /// anything, so `CLIENT LIST` answered OK, `CLIENT PAUSE` claimed a pause
    /// that never happened, and a typo was accepted (0.9.2 release test).
    fn handle_client_more(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        let sub = args[1].to_ascii_uppercase();
        let arg = args.get(2).map(|a| a.to_ascii_uppercase());
        let reply: Result<Option<i64>, String> = match (sub.as_slice(), arg.as_deref()) {
            (b"INFO", _) => {
                let mut line = String::with_capacity(CLIENT_LINE_BYTES);
                self.write_client_line(&mut line, fd);
                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                return resp::bulk(out, line.as_bytes());
            }
            (b"LIST", _) => return self.handle_client_list(fd, &args[2..]),
            (b"SETINFO", _) => return self.handle_client_setinfo(fd, args),
            (b"GETREDIR", _) => Ok(Some(self.conns.get(&fd).map_or(-1, |c| {
                c.track.redir()
            }))),
            // This server never evicts a client, so NO-EVICT is already true.
            (b"NO-EVICT", Some(b"ON" | b"OFF")) => Ok(None),
            // Every read here refreshes the key's recency; there is no way to
            // read without touching, so only the default can be agreed to.
            (b"NO-TOUCH", Some(b"OFF")) => Ok(None),
            (b"NO-TOUCH", Some(b"ON")) => Err("ERR CLIENT NO-TOUCH ON is not supported: \
                 every read refreshes the key's recency"
                .into()),
            (b"REPLY", Some(b"ON")) => Ok(None),
            (b"REPLY", Some(b"OFF" | b"SKIP")) => Err(format!(
                "ERR CLIENT REPLY {} is not supported: every command is answered",
                String::from_utf8_lossy(arg.as_deref().unwrap_or_default())
            )),
            (b"NO-EVICT" | b"NO-TOUCH" | b"REPLY", _) => Err("ERR syntax error".into()),
            // Nothing is ever paused, so there is nothing to resume.
            (b"UNPAUSE", _) => Ok(None),
            // No command here blocks, so no client is ever unblocked.
            (b"UNBLOCK", Some(_)) => Ok(Some(0)),
            (b"PAUSE" | b"TRACKINGINFO", _) => Err(format!(
                "ERR CLIENT {} is not supported",
                String::from_utf8_lossy(&sub)
            )),
            _ => Err(unknown_subcommand("CLIENT", &args[1])),
        };
        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
        match reply {
            Ok(Some(n)) => resp::integer(out, n),
            Ok(None) => resp::simple(out, "OK"),
            Err(msg) => resp::error(out, &msg),
        }
    }

    /// `CLIENT SETINFO LIB-NAME|LIB-VER <value>`, kept so `CLIENT LIST` can show
    /// it back, as Redis does.
    fn handle_client_setinfo(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        let attr = args[2].to_ascii_uppercase();
        let value = args[3].clone();
        let c = self.conns.get_mut(&fd).unwrap();
        let slot = match attr.as_slice() {
            b"LIB-NAME" => &mut c.lib_name,
            b"LIB-VER" => &mut c.lib_ver,
            _ => {
                let msg = format!("ERR Unrecognized option '{}'", String::from_utf8_lossy(&args[2]));
                return resp::error(&mut c.wbuf, &msg);
            }
        };
        // The same rule as a client name: one field in CLIENT LIST.
        if !one_client_field(&value) {
            let msg = format!(
                "ERR {} cannot contain spaces, newlines or special characters.",
                String::from_utf8_lossy(&attr).to_ascii_lowercase()
            );
            return resp::error(&mut c.wbuf, &msg);
        }
        *slot = value;
        resp::simple(&mut c.wbuf, "OK");
    }

    /// `CLIENT LIST [TYPE normal|pubsub|master|replica] [ID id ...]`: one line
    /// per connection on this worker, ordered by id.
    fn handle_client_list(&mut self, fd: RawFd, filter: &[Vec<u8>]) {
        let keep = match client_list_filter(filter) {
            Ok(k) => k,
            Err(msg) => {
                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                return resp::error(out, &msg);
            }
        };
        let mut fds: Vec<(u64, RawFd)> = self
            .conns
            .iter()
            .filter(|(_, c)| keep.matches(c) && self.client_in_scope(fd, c))
            .map(|(&f, c)| (c.id, f))
            .collect();
        fds.sort_unstable();
        let mut body = String::with_capacity(fds.len() * CLIENT_LINE_BYTES);
        for &(_, f) in &fds {
            self.write_client_line(&mut body, f);
        }
        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
        resp::bulk(out, body.as_bytes());
    }

    /// One `CLIENT LIST` line in Redis's format, with only the fields this
    /// worker knows. Redis's idle, flags, buffer and memory fields are left
    /// out rather than filled with numbers that would look measured.
    fn write_client_line(&self, buf: &mut String, fd: RawFd) {
        use std::fmt::Write as _;
        let Some(c) = self.conns.get(&fd) else { return };
        let lossy = String::from_utf8_lossy;
        // Writing to a String cannot fail.
        let _ = writeln!(
            buf,
            "id={} addr={} laddr={} fd={fd} name={} age={} db=0 sub={} psub={} ssub={} \
             multi={} watch={} user={} redir={} resp={} lib-name={} lib-ver={}",
            c.id,
            sock_addr(fd, true),
            sock_addr(fd, false),
            lossy(&c.name),
            c.since.elapsed().as_secs(),
            c.subs.len(),
            c.psubs.len(),
            c.ssubs.len(),
            if c.in_multi { c.queued.len() as i64 } else { -1 },
            c.watch.len(),
            c.user_name(),
            c.track.redir(),
            if c.resp3 { 3 } else { 2 },
            lossy(&c.lib_name),
            lossy(&c.lib_ver),
        );
    }

    /// `CLIENT KILL <filter> <value> ...` with Redis's ID, USER and SKIPME
    /// filters: every live connection matching all of them is closed, and the
    /// reply is how many, as Redis's filter form answers. The caller is skipped
    /// unless `SKIPME no`, and is then closed once its reply is written.
    ///
    /// The other forms (the old `CLIENT KILL addr:port`, ADDR, LADDR, TYPE,
    /// MAXAGE) are refused with an error. They used to fall through to the
    /// catch-all that answers OK, so a caller was told connections were closed
    /// when none was (0.9.2 release test).
    fn handle_client_kill(&mut self, fd: RawFd, filters: &[Vec<u8>]) {
        let filter = match self.parse_kill_filter(filters) {
            Ok(f) => f,
            Err(msg) => {
                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                resp::error(out, &msg);
                return;
            }
        };
        // With an ID, the one connection it can be, from the id index; only a
        // USER-only filter has to look at every connection.
        let candidates: Vec<RawFd> = match filter.id {
            Some(id) => self.fd_of_client(id).into_iter().collect(),
            None => self.conns.keys().copied().collect(),
        };
        let victims: Vec<RawFd> = candidates
            .into_iter()
            .filter(|v| {
                self.conns.get(v).is_some_and(|c| {
                    self.client_in_scope(fd, c) && filter.matches(*v == fd, c)
                })
            })
            .collect();
        let c = self.conns.get_mut(&fd).unwrap();
        resp::integer(&mut c.wbuf, victims.len() as i64);
        for v in victims {
            if v == fd {
                self.conns.get_mut(&fd).unwrap().closing = true;
            } else {
                // Shut the socket rather than tear the connection down here:
                // the poller then reports it readable at EOF, and the ordinary
                // close path runs, with all of its unsubscribe and untrack
                // bookkeeping, at a point where nothing else holds the fd.
                unsafe { libc::shutdown(v, libc::SHUT_RDWR) };
            }
        }
    }

    /// The filters of a `CLIENT KILL`, or the error Redis gives for them.
    fn parse_kill_filter(&self, args: &[Vec<u8>]) -> Result<KillFilter, String> {
        if args.len() == 1 {
            return Err("ERR CLIENT KILL <addr> is not supported; use CLIENT KILL ID <id> or USER <name>".into());
        }
        if args.len() % 2 != 0 {
            return Err("ERR syntax error".into());
        }
        let mut f = KillFilter { id: None, user: None, skipme: true };
        for pair in args.chunks(2) {
            let value = &pair[1];
            match pair[0].to_ascii_uppercase().as_slice() {
                b"ID" => match resp::arg_int(value) {
                    Some(id) if id > 0 => f.id = Some(id as u64),
                    _ => return Err("ERR client-id should be greater than 0".into()),
                },
                b"USER" => {
                    let user = String::from_utf8_lossy(value).into_owned();
                    if !self.user_exists(&user) {
                        return Err(format!("ERR No such user '{user}'"));
                    }
                    f.user = Some(user);
                }
                b"SKIPME" => match value.to_ascii_uppercase().as_slice() {
                    b"YES" => f.skipme = true,
                    b"NO" => f.skipme = false,
                    _ => return Err("ERR syntax error".into()),
                },
                b"ADDR" | b"LADDR" | b"TYPE" | b"MAXAGE" => {
                    let name = String::from_utf8_lossy(&pair[0]).to_ascii_uppercase();
                    return Err(format!(
                        "ERR CLIENT KILL {name} is not supported; use the ID, USER or SKIPME filters"
                    ));
                }
                _ => return Err("ERR syntax error".into()),
            }
        }
        Ok(f)
    }

    /// Whether `user` is a RESP user here: one with a credential, or `default`,
    /// which Redis always has and which every connection is before it logs in.
    fn user_exists(&self, user: &str) -> bool {
        user == DEFAULT_USER || self.auth.as_ref().is_some_and(|a| a.creds.contains_key(user))
    }

    /// `CLIENT TRACKING ON|OFF [REDIRECT id] [PREFIX p ...] [BCAST] [OPTIN] [OPTOUT]
    /// [NOLOOP]`. ON without REDIRECT needs a RESP3 connection (the invalidations
    /// arrive as push frames); with REDIRECT the pushes go to another client id, so
    /// a RESP2 connection may track too. Rejects the combinations Valkey rejects
    /// (OPTIN with OPTOUT; PREFIX without BCAST) so a client that mis-negotiates
    /// hears about it rather than silently getting the wrong invalidations.
    fn handle_tracking(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        let onoff = args.get(2).map(|a| a.to_ascii_uppercase());
        match onoff.as_deref() {
            Some(b"OFF") => {
                self.bcast_subs.remove(&fd);
                self.untrack_fd(fd);
                let was_on = self.conns.get(&fd).map(|c| c.track.on).unwrap_or(false);
                let c = self.conns.get_mut(&fd).unwrap();
                c.track = Tracking::default();
                resp::simple(&mut c.wbuf, "OK");
                if was_on {
                    if let Some(bus) = &self.bus {
                        bus.tracker_remove();
                    }
                }
            }
            Some(b"ON") => {
                let resp3 = self.conns.get(&fd).map(|c| c.resp3).unwrap_or(false);
                let mut t = Tracking { on: true, ..Tracking::default() };
                let mut raw_prefixes: Vec<Vec<u8>> = Vec::new();
                let mut i = 3;
                while i < args.len() {
                    match args[i].to_ascii_uppercase().as_slice() {
                        b"REDIRECT" if i + 1 < args.len() => {
                            let id: i64 = resp::arg_int(&args[i + 1])
                                .unwrap_or(-1);
                            // 0 means "no redirect"; otherwise the id must be a live
                            // client in the caller's tenant scope. The id is what is
                            // kept, not its fd: see `redirect`.
                            let live = id == 0
                                || (id > 0
                                    && self.fd_of_client(id as u64).is_some_and(|target| {
                                        self.conns
                                            .get(&target)
                                            .is_some_and(|c| self.client_in_scope(fd, c))
                                    }));
                            if !live {
                                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                                resp::error(
                                    out,
                                    "ERR The client ID you want redirect to does not exist",
                                );
                                return;
                            }
                            t.redirect = id as u64;
                            i += 2;
                        }
                        b"PREFIX" if i + 1 < args.len() => {
                            raw_prefixes.push(args[i + 1].clone());
                            i += 2;
                        }
                        b"BCAST" => {
                            t.bcast = true;
                            i += 1;
                        }
                        b"OPTIN" => {
                            t.optin = true;
                            i += 1;
                        }
                        b"OPTOUT" => {
                            t.optout = true;
                            i += 1;
                        }
                        b"NOLOOP" => {
                            // Accepted: this server never echoes an invalidation to
                            // the connection that issued the write (see invalidate_key),
                            // so NOLOOP is already the effective behaviour.
                            i += 1;
                        }
                        _ => {
                            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                            resp::error(out, "ERR syntax error in CLIENT TRACKING");
                            return;
                        }
                    }
                }
                // Validate the negotiated combination.
                let err = if t.optin && t.optout {
                    Some("ERR You can't specify both OPTIN mode and OPTOUT mode")
                } else if !raw_prefixes.is_empty() && !t.bcast {
                    Some("ERR PREFIX option requires BCAST mode to be enabled")
                } else if (t.optin || t.optout) && t.bcast {
                    Some("ERR OPTIN and OPTOUT are not compatible with BCAST")
                } else if t.redirect == 0 && !resp3 {
                    Some("ERR Client tracking requires RESP3; send HELLO 3 first or REDIRECT to a client")
                } else {
                    None
                };
                if let Some(msg) = err {
                    let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                    resp::error(out, msg);
                    return;
                }
                // Scope the client-facing prefixes to this tenant so BCAST matches
                // the scoped keys the write path sees.
                t.prefixes = raw_prefixes.iter().map(|p| self.scope_name(fd, p)).collect();
                // Re-negotiating from a previous mode: clear any stale registrations.
                self.untrack_fd(fd);
                if t.bcast {
                    self.bcast_subs.insert(fd);
                } else {
                    self.bcast_subs.remove(&fd);
                }
                let was_on = self.conns.get(&fd).map(|c| c.track.on).unwrap_or(false);
                let c = self.conns.get_mut(&fd).unwrap();
                c.track = t;
                resp::simple(&mut c.wbuf, "OK");
                // Count this connection toward the cross-worker tracking gate the
                // first time it turns tracking on (re-negotiating an already-on
                // connection does not double-count).
                if !was_on {
                    if let Some(bus) = &self.bus {
                        bus.tracker_add();
                    }
                }
            }
            _ => {
                let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
                resp::error(out, "ERR syntax error in CLIENT TRACKING");
            }
        }
    }

    /// Send an `invalidate` push for `key` to every connection tracking it, then
    /// drop the entry (Redis drops a key from the table once it invalidates; the
    /// client re-reads to re-track). Each tracker sees the key in its own
    /// tenant-facing (unscoped) form. Guarded by the live conn's `tracking`+`resp3`
    /// so a reused fd can never receive a stray push into a non-tracking stream.
    fn invalidate_key(&mut self, key: &[u8], except: RawFd) {
        // Default / OPTIN / OPTOUT trackers that recorded a read of this key.
        if let Some(fds) = self.tracked.remove(key) {
            for reader in fds {
                // Skip the writer itself (NOLOOP): it already knows it changed the
                // key, and flushing its own fd mid-command would race the ack.
                if reader == except {
                    continue;
                }
                let prefix = self.conn_prefix(reader);
                let facing = strip_scope(key, &prefix).to_vec();
                self.deliver_invalidation(reader, Some(&facing));
            }
        }
        // BCAST trackers: no per-read table; a write matches the key against each
        // broadcasting connection's registered prefixes (empty => whole keyspace).
        if !self.bcast_subs.is_empty() {
            let readers: Vec<RawFd> = self
                .bcast_subs
                .iter()
                .copied()
                .filter(|&r| r != except)
                .filter(|&r| {
                    self.conns
                        .get(&r)
                        .map_or(false, |c| bcast_matches(&c.track.prefixes, key))
                })
                .collect();
            for reader in readers {
                let prefix = self.conn_prefix(reader);
                let facing = strip_scope(key, &prefix).to_vec();
                self.deliver_invalidation(reader, Some(&facing));
            }
        }
    }

    /// Fan a client-side-caching invalidation out to the other workers over the
    /// Bus so each notifies its own trackers (`None` = whole keyspace, for FLUSH).
    /// A no-op without a Bus (the single-worker in-PG extension) and skipped
    /// entirely when no connection anywhere is tracking, so a write pays only one
    /// relaxed atomic load when client-side caching is unused. Cross-worker
    /// invalidation is conservative: workers own independent keyspace segments, so
    /// a same-named key on another worker may be told to drop a still-valid cache
    /// entry (it re-fetches and never serves stale data). It is exactly right once a
    /// worker set shares one store.
    fn broadcast_invalidation(&self, key: Option<&[u8]>) {
        if let Some(bus) = &self.bus {
            if bus.tracking_active() {
                bus.invalidate(self.worker_id, key);
            }
        }
    }

    /// Deliver one invalidation to `reader`'s sink. The sink is the REDIRECT
    /// target when set, else `reader` itself: a RESP3 sink receives a push
    /// (`>2 invalidate …`), a RESP2 sink (only reachable via REDIRECT) the pub/sub
    /// message form on `__redis__:invalidate`. `facing` is the tenant-facing key,
    /// or `None` for the whole-keyspace (FLUSH) signal.
    fn deliver_invalidation(&mut self, reader: RawFd, facing: Option<&[u8]>) {
        let target = match self.conns.get(&reader) {
            Some(c) if c.track.redirect != 0 => match self.fd_of_client(c.track.redirect) {
                Some(target) => target,
                None => return, // the target has closed; its fd may be someone else's now
            },
            Some(_) => reader,
            None => return,
        };
        let resp3 = match self.conns.get(&target) {
            Some(c) => c.resp3,
            None => return, // redirect target already gone
        };
        let out = &mut self.conns.get_mut(&target).unwrap().wbuf;
        if resp3 {
            resp::push_header(out, 2, true);
            resp::bulk(out, b"invalidate");
        } else {
            resp::array_header(out, 3);
            resp::bulk(out, b"message");
            resp::bulk(out, b"__redis__:invalidate");
        }
        match facing {
            Some(k) => {
                resp::array_header(out, 1);
                resp::bulk(out, k);
            }
            None => resp::null(out, resp3),
        }
        self.flush(target);
    }

    /// Invalidate everything (FLUSHALL/FLUSHDB): send a null `invalidate` (Redis's
    /// "the whole keyspace changed" signal) to every tracking connection (except
    /// the caller) and clear the per-read table.
    fn invalidate_all(&mut self, except: RawFd) {
        self.tracked.clear();
        let readers: Vec<RawFd> = self
            .conns
            .iter()
            .filter(|(&f, c)| f != except && c.track.on)
            .map(|(&f, _)| f)
            .collect();
        for reader in readers {
            self.deliver_invalidation(reader, None);
        }
    }

    /// Whether a read from `fd` should be recorded in the per-read `tracked`
    /// table: tracking on, not BCAST, and, under OPTIN, the previous command was
    /// `CLIENT CACHING YES`; under OPTOUT, it was not `CLIENT CACHING NO`.
    fn should_record_reads(&self, fd: RawFd) -> bool {
        match self.conns.get(&fd) {
            Some(c) if c.track.on && !c.track.bcast => {
                if c.track.optin {
                    c.track.caching == Some(true)
                } else if c.track.optout {
                    c.track.caching != Some(false)
                } else {
                    true
                }
            }
            _ => false,
        }
    }

    /// Remove `fd` from every tracked-key set (on CLIENT TRACKING OFF or close).
    fn untrack_fd(&mut self, fd: RawFd) {
        self.tracked.retain(|_, fds| {
            fds.remove(&fd);
            !fds.is_empty()
        });
    }

    /// SUBSCRIBE / PSUBSCRIBE: register the connection on each channel/pattern and
    /// reply with a confirmation carrying the running subscription count.
    fn handle_subscribe(&mut self, fd: RawFd, args: &[Vec<u8>], pattern: bool) {
        if args.len() < 2 {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            let name: &[u8] = if pattern { b"psubscribe" } else { b"subscribe" };
            resp::error(out, &arity::message(name));
            return;
        }
        let word: &[u8] = if pattern { b"psubscribe" } else { b"subscribe" };
        for ch in &args[1..] {
            // Store the tenant-scoped name internally; reply with the client's.
            let eff = self.scope_name(fd, ch);
            let fresh = if pattern {
                self.patterns.entry(eff.clone()).or_default().insert(fd)
            } else {
                self.channels.entry(eff.clone()).or_default().insert(fd)
            };
            // Advertise the new subscriber to the cross-worker routing table so
            // remote PUBLISHes reach it (once per genuinely-new fd+key).
            if fresh {
                if let Some(bus) = &self.bus {
                    bus.subscribe(self.worker_id, &eff, pattern);
                }
            }
            let count = {
                let c = self.conns.get_mut(&fd).unwrap();
                if pattern {
                    c.psubs.insert(eff);
                } else {
                    c.subs.insert(eff);
                }
                c.subs.len() + c.psubs.len()
            };
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::array_header(out, 3);
            resp::bulk(out, word);
            resp::bulk(out, ch);
            resp::integer(out, count as i64);
        }
        self.flush(fd);
    }

    /// UNSUBSCRIBE / PUNSUBSCRIBE: remove the given channels/patterns (all, if
    /// none given) and reply with a confirmation per channel.
    fn handle_unsubscribe(&mut self, fd: RawFd, args: &[Vec<u8>], pattern: bool) {
        let word: &[u8] = if pattern { b"punsubscribe" } else { b"unsubscribe" };
        // Which channels to drop, as (internal scoped name, client-facing name):
        // the named ones (scope them), or everything currently held (stored
        // scoped -> strip the prefix for the reply).
        let list: Vec<(Vec<u8>, Vec<u8>)> = if args.len() >= 2 {
            args[1..].iter().map(|a| (self.scope_name(fd, a), a.clone())).collect()
        } else {
            let prefix = self.conn_prefix(fd);
            self.conns
                .get(&fd)
                .map(|c| {
                    let held: Vec<Vec<u8>> = if pattern {
                        c.psubs.iter().cloned().collect()
                    } else {
                        c.subs.iter().cloned().collect()
                    };
                    held.into_iter()
                        .map(|s| {
                            let facing = strip_scope(&s, &prefix).to_vec();
                            (s, facing)
                        })
                        .collect()
                })
                .unwrap_or_default()
        };
        if list.is_empty() {
            // Nothing subscribed: Redis still replies with a nil-channel frame.
            let count = self
                .conns
                .get(&fd)
                .map(|c| c.subs.len() + c.psubs.len())
                .unwrap_or(0);
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::array_header(out, 3);
            resp::bulk(out, word);
            resp::nil(out);
            resp::integer(out, count as i64);
            self.flush(fd);
            return;
        }
        for (ch, facing) in &list {
            let removed = if pattern {
                match self.patterns.get_mut(ch) {
                    Some(set) => {
                        let r = set.remove(&fd);
                        if set.is_empty() {
                            self.patterns.remove(ch);
                        }
                        r
                    }
                    None => false,
                }
            } else {
                match self.channels.get_mut(ch) {
                    Some(set) => {
                        let r = set.remove(&fd);
                        if set.is_empty() {
                            self.channels.remove(ch);
                        }
                        r
                    }
                    None => false,
                }
            };
            if removed {
                if let Some(bus) = &self.bus {
                    bus.unsubscribe(self.worker_id, ch, pattern);
                }
            }
            let count = {
                let c = self.conns.get_mut(&fd).unwrap();
                if pattern {
                    c.psubs.remove(ch);
                } else {
                    c.subs.remove(ch);
                }
                c.subs.len() + c.psubs.len()
            };
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::array_header(out, 3);
            resp::bulk(out, word);
            resp::bulk(out, facing);
            resp::integer(out, count as i64);
        }
        self.flush(fd);
    }

    /// PUBLISH channel message: deliver to every local channel subscriber and
    /// every pattern subscriber whose glob matches, returning the delivery count.
    fn handle_publish(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        if args.len() != 3 {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, &arity::message(b"publish"));
            return;
        }
        let channel = self.scope_name(fd, &args[1]); // tenant-scoped internally
        let msg = args[2].clone();
        // Deliver to subscribers on this worker, then (if part of a scale-out
        // Bus) route to subscribers on the other workers.
        let mut receivers = self.deliver_local(&channel, &msg) as i64;
        if let Some(bus) = self.bus.clone() {
            receivers += bus.publish(self.worker_id, &channel, &msg, |p, c| glob_match(p, c)) as i64;
        }
        // The publisher may have been one of the subscribers: RESP3 allows
        // PUBLISH while subscribed, so a single message large enough to cross
        // the output-buffer limit closes the very connection this reply is for.
        // There is nobody left to tell, and unwrapping here crashed the worker.
        let Some(c) = self.conns.get_mut(&fd) else {
            return;
        };
        let out = &mut c.wbuf;
        resp::integer(out, receivers);
        self.flush(fd);
    }

    /// Deliver `msg` to every subscriber *on this worker* (direct channel
    /// subscribers and pattern subscribers whose glob matches) and flush them.
    /// Returns the local receiver count. Local-only: it never touches the Bus,
    /// so it is safe to call both for a PUBLISH originating here and for a
    /// message routed in from another worker (no re-broadcast loop).
    fn deliver_local(&mut self, channel: &[u8], msg: &[u8]) -> usize {
        // Collect targets first (releases the channels/patterns borrows).
        let mut targets: Vec<(RawFd, Option<Vec<u8>>)> = Vec::new();
        if let Some(set) = self.channels.get(channel) {
            for &sfd in set {
                targets.push((sfd, None));
            }
        }
        for (pat, set) in &self.patterns {
            if glob_match(pat, channel) {
                for &sfd in set {
                    targets.push((sfd, Some(pat.clone())));
                }
            }
        }
        let mut receivers = 0usize;
        for (sfd, pat) in &targets {
            // Show each subscriber its OWN unscoped view: strip that connection's
            // tenant prefix from the channel (and matched pattern). All matches of
            // a scoped channel share its tenant, so this restores the client's name.
            let prefix = self.conn_prefix(*sfd);
            let fch = strip_scope(channel, &prefix);
            let fpat = pat.as_ref().map(|p| strip_scope(p, &prefix));
            if let Some(c) = self.conns.get_mut(sfd) {
                // RESP3 delivers pub/sub out-of-band as a push (`>`) frame; RESP2
                // uses a normal array. push_header emits the right one.
                match fpat {
                    None => {
                        resp::push_header(&mut c.wbuf, 3, c.resp3);
                        resp::bulk(&mut c.wbuf, b"message");
                        resp::bulk(&mut c.wbuf, fch);
                        resp::bulk(&mut c.wbuf, msg);
                    }
                    Some(p) => {
                        resp::push_header(&mut c.wbuf, 4, c.resp3);
                        resp::bulk(&mut c.wbuf, b"pmessage");
                        resp::bulk(&mut c.wbuf, p);
                        resp::bulk(&mut c.wbuf, fch);
                        resp::bulk(&mut c.wbuf, msg);
                    }
                }
                receivers += 1;
            }
        }
        // Flush deliveries (dedup fds so a doubly-subscribed conn flushes once).
        let mut flushed: HashSet<RawFd> = HashSet::new();
        for (sfd, _) in &targets {
            if flushed.insert(*sfd) {
                self.flush(*sfd);
            }
        }
        self.enforce_pubsub_buf_limit(&flushed);
        receivers
    }

    /// Refuse a shard channel this worker does not own, with the `MOVED` a
    /// cluster client already knows how to follow.
    ///
    /// The slot is taken from the TENANT-SCOPED name, matching how keys are
    /// routed: scoping happens before routing everywhere else in this server,
    /// and two tenants using the same client-facing channel name must land
    /// wherever their own scoped name hashes to, not on a shared worker.
    ///
    /// Returns false once an error has been written.
    fn shard_owner_ok(&mut self, fd: RawFd, scoped: &[u8]) -> bool {
        let Some(r) = &self.routing else {
            return true; // single worker: it owns everything
        };
        let owner = crc16::key_owner(scoped, r.nworkers);
        if owner == r.index {
            return true;
        }
        let slot = crc16::key_slot(scoped);
        let ep = r.endpoints.get(owner).cloned().unwrap_or_default();
        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
        resp::error(out, &format!("MOVED {slot} {ep}"));
        false
    }

    /// `SSUBSCRIBE channel [channel ...]`.
    ///
    /// The count in each confirmation is the connection's SHARD subscriptions
    /// only. Redis keeps that counter separate from the channel+pattern one --
    /// verified against 7.0.15 -- and a client that tracks both would drift if
    /// we merged them.
    fn handle_ssubscribe(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        if args.len() < 2 {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, &arity::message(b"ssubscribe"));
            self.flush(fd);
            return;
        }
        for ch in &args[1..] {
            let eff = self.scope_name(fd, ch);
            if !self.shard_owner_ok(fd, &eff) {
                self.flush(fd);
                return;
            }
            self.shard_channels.entry(eff.clone()).or_default().insert(fd);
            let count = {
                let c = self.conns.get_mut(&fd).unwrap();
                c.ssubs.insert(eff);
                c.ssubs.len()
            };
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::push_header(out, 3, false);
            resp::bulk(out, b"ssubscribe");
            resp::bulk(out, ch);
            resp::integer(out, count as i64);
        }
        self.flush(fd);
    }

    /// `SUNSUBSCRIBE [channel ...]`; bare form drops every shard subscription.
    fn handle_sunsubscribe(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        // Named channels are scoped; the bare form takes what this connection
        // actually holds, which is already scoped.
        let targets: Vec<(Vec<u8>, Vec<u8>)> = if args.len() > 1 {
            args[1..]
                .iter()
                .map(|ch| (self.scope_name(fd, ch), ch.clone()))
                .collect()
        } else {
            let prefix = self.conn_prefix(fd);
            self.conns
                .get(&fd)
                .map(|c| {
                    c.ssubs
                        .iter()
                        .map(|e| (e.clone(), strip_scope(e, &prefix).to_vec()))
                        .collect()
                })
                .unwrap_or_default()
        };
        // Redis still confirms a bare SUNSUBSCRIBE that had nothing to drop.
        if targets.is_empty() {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::push_header(out, 3, false);
            resp::bulk(out, b"sunsubscribe");
            resp::null(out, false);
            resp::integer(out, 0);
            self.flush(fd);
            return;
        }
        for (eff, shown) in targets {
            if let Some(set) = self.shard_channels.get_mut(&eff) {
                set.remove(&fd);
                if set.is_empty() {
                    self.shard_channels.remove(&eff);
                }
            }
            let count = {
                let c = self.conns.get_mut(&fd).unwrap();
                c.ssubs.remove(&eff);
                c.ssubs.len()
            };
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::push_header(out, 3, false);
            resp::bulk(out, b"sunsubscribe");
            resp::bulk(out, &shown);
            resp::integer(out, count as i64);
        }
        self.flush(fd);
    }

    /// `SPUBLISH channel message`.
    ///
    /// Delivered only to this worker's shard subscribers, and that is complete
    /// rather than partial: every subscriber to a channel this worker owns is
    /// on this worker, because `SSUBSCRIBE` anywhere else was redirected here.
    /// So no bus traffic, no fan-out to N workers, and adding workers does not
    /// make publishing more expensive -- the scaling problem classic pub/sub
    /// has, and the reason redis 7 introduced this.
    fn handle_spublish(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        if args.len() != 3 {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, &arity::message(b"spublish"));
            self.flush(fd);
            return;
        }
        let channel = self.scope_name(fd, &args[1]);
        if !self.shard_owner_ok(fd, &channel) {
            self.flush(fd);
            return;
        }
        let msg = args[2].clone();
        let receivers = self.deliver_shard(&channel, &msg) as i64;
        // As in handle_publish: the publisher may have been a subscriber this
        // delivery just disconnected for exceeding its output-buffer limit.
        let Some(c) = self.conns.get_mut(&fd) else {
            return;
        };
        let out = &mut c.wbuf;
        resp::integer(out, receivers);
        self.flush(fd);
    }

    /// Disconnect any of `fds` whose undelivered pub/sub has passed the limit.
    ///
    /// Called after a delivery round has flushed: what is left in the buffer is
    /// what the socket would not take, so this measures a subscriber that is not
    /// keeping up rather than one that simply has a message in flight.
    ///
    /// Disconnecting is the same choice redis makes, and it is the only one
    /// available. The message cannot be held (that is the leak) and it cannot be
    /// dropped silently while leaving the connection open, because a subscriber
    /// that has missed messages but is still subscribed looks exactly like one
    /// that has not -- a closed connection is the only signal a client can act
    /// on. It is logged with the fd and the byte count so an operator can tell
    /// which client was too slow.
    fn enforce_pubsub_buf_limit(&mut self, fds: &HashSet<RawFd>) {
        if self.pubsub_buf_limit == 0 {
            return;
        }
        let over: Vec<RawFd> = fds
            .iter()
            .copied()
            .filter(|fd| {
                self.conns
                    .get(fd)
                    .map(|c| c.held_reply_bytes() > self.pubsub_buf_limit)
                    .unwrap_or(false)
            })
            .collect();
        for fd in over {
            let held = self.conns.get(&fd).map(|c| c.held_reply_bytes()).unwrap_or(0);
            eprintln!(
                "pg_keyspace: disconnecting subscriber fd {fd}: {held} bytes of undelivered \
                 pub/sub, over the {} byte limit. It subscribed and stopped reading; holding \
                 more would grow this worker without bound.",
                self.pubsub_buf_limit
            );
            self.close(fd);
        }
    }

    /// Deliver an `smessage` frame to this worker's shard subscribers.
    fn deliver_shard(&mut self, channel: &[u8], msg: &[u8]) -> usize {
        let targets: Vec<RawFd> = match self.shard_channels.get(channel) {
            Some(set) => set.iter().copied().collect(),
            None => return 0,
        };
        let mut receivers = 0usize;
        for sfd in &targets {
            // Each subscriber sees its own unscoped name, as with `message`.
            let prefix = self.conn_prefix(*sfd);
            let fch = strip_scope(channel, &prefix);
            if let Some(c) = self.conns.get_mut(sfd) {
                resp::push_header(&mut c.wbuf, 3, c.resp3);
                resp::bulk(&mut c.wbuf, b"smessage");
                resp::bulk(&mut c.wbuf, fch);
                resp::bulk(&mut c.wbuf, msg);
                receivers += 1;
            }
        }
        let flushed: HashSet<RawFd> = targets.iter().copied().collect();
        for sfd in &flushed {
            self.flush(*sfd);
        }
        self.enforce_pubsub_buf_limit(&flushed);
        receivers
    }

    /// Every live channel and pattern this instance holds subscribers for, as
    /// `(name, is_pattern, subscribers)`.
    ///
    /// The cross-worker routing table is the source, because it is the only
    /// instance-wide view and every local subscription registers there. Local
    /// maps are merged in solely to cover a name longer than
    /// `pubsub_shm::MAX_CHAN`, which the table refuses to record but this
    /// worker still delivers to: telling a client that a channel it is
    /// subscribed to does not exist would be a stranger answer than listing it.
    fn pubsub_routes(&self) -> Vec<(Vec<u8>, bool, usize)> {
        let mut out = match &self.bus {
            Some(b) => b.routes(),
            None => Vec::new(),
        };
        let seen: HashSet<(Vec<u8>, bool)> =
            out.iter().map(|(k, p, _)| (k.clone(), *p)).collect();
        for (pattern, table) in [(false, &self.channels), (true, &self.patterns)] {
            for (name, fds) in table {
                if !fds.is_empty() && !seen.contains(&(name.clone(), pattern)) {
                    out.push((name.clone(), pattern, fds.len()));
                }
            }
        }
        out
    }

    /// `PUBSUB CHANNELS [pattern]` | `PUBSUB NUMSUB [channel ...]` | `PUBSUB NUMPAT`.
    ///
    /// Answered for the whole instance rather than for the worker this
    /// connection landed on. Redis Cluster answers per node; this deliberately
    /// does not, because the two are not the same shape of thing. A Redis
    /// Cluster node is a peer the client chose; a pg_keyspace worker is an
    /// implementation detail of one cache, and which one a connection landed on
    /// is not something the client picked or can reason about. Recorded as a
    /// deliberate divergence in the README.
    ///
    /// Tenant-scoped connections see only their own namespace, with the
    /// `{tenant}:` prefix stripped on the way out. That is not decoration:
    /// channel enumeration is precisely the leak scoping exists to stop, since
    /// a tenant that can list another's channels learns what it is doing
    /// without receiving a single message.
    fn handle_pubsub(&mut self, fd: RawFd, args: &[Vec<u8>]) {
        if args.len() < 2 {
            let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
            resp::error(out, &arity::message(b"pubsub"));
            self.flush(fd);
            return;
        }
        let sub = args[1].to_ascii_uppercase();
        let prefix = self.conn_prefix(fd);
        let routes = self.pubsub_routes();
        let shard: Vec<(Vec<u8>, usize)> = self
            .shard_channels
            .iter()
            .filter(|(_, fds)| !fds.is_empty())
            .map(|(n, fds)| (n.clone(), fds.len()))
            .collect();
        // What this connection may see, already stripped back to the name it
        // would itself have subscribed with.
        let visible = |name: &[u8]| -> Option<Vec<u8>> {
            match &prefix {
                Some(p) => name.starts_with(p.as_slice()).then(|| name[p.len()..].to_vec()),
                None => Some(name.to_vec()),
            }
        };
        let out = &mut self.conns.get_mut(&fd).unwrap().wbuf;
        match sub.as_slice() {
            b"CHANNELS" if args.len() <= 3 => {
                let mut names: Vec<Vec<u8>> = routes
                    .iter()
                    .filter(|(_, pat, _)| !pat)
                    .filter_map(|(n, _, _)| visible(n))
                    .filter(|n| args.get(2).map_or(true, |p| glob_match(p, n)))
                    .collect();
                // Redis leaves this in hash order; sorting costs nothing at
                // these sizes and makes the reply diffable in a test.
                names.sort();
                resp::array_header(out, names.len());
                for n in &names {
                    resp::bulk(out, n);
                }
            }
            b"NUMSUB" => {
                resp::array_header(out, (args.len() - 2) * 2);
                for ch in &args[2..] {
                    let want: Vec<u8> = match &prefix {
                        Some(p) => [p.as_slice(), ch.as_slice()].concat(),
                        None => ch.clone(),
                    };
                    let n = routes
                        .iter()
                        .find(|(name, pat, _)| !pat && *name == want)
                        .map_or(0, |(_, _, c)| *c);
                    resp::bulk(out, ch);
                    resp::integer(out, n as i64);
                }
            }
            b"NUMPAT" if args.len() == 2 => {
                let n = routes
                    .iter()
                    .filter(|(_, pat, _)| *pat)
                    .filter(|(name, _, _)| visible(name).is_some())
                    .count();
                resp::integer(out, n as i64);
            }
            // Shard channels are a separate namespace, so these read the shard
            // map rather than the routing table. Worker-local is the COMPLETE
            // answer here, not a partial one: every subscriber to a channel
            // this worker owns is on this worker.
            b"SHARDCHANNELS" if args.len() <= 3 => {
                let mut names: Vec<Vec<u8>> = shard
                    .iter()
                    .filter_map(|(n, _)| visible(n))
                    .filter(|n| args.get(2).map_or(true, |p| glob_match(p, n)))
                    .collect();
                names.sort();
                resp::array_header(out, names.len());
                for n in &names {
                    resp::bulk(out, n);
                }
            }
            b"SHARDNUMSUB" => {
                resp::array_header(out, (args.len() - 2) * 2);
                for ch in &args[2..] {
                    let want: Vec<u8> = match &prefix {
                        Some(p) => [p.as_slice(), ch.as_slice()].concat(),
                        None => ch.clone(),
                    };
                    let n = shard.iter().find(|(name, _)| **name == want).map_or(0, |(_, c)| *c);
                    resp::bulk(out, ch);
                    resp::integer(out, n as i64);
                }
            }
            // The HELP text lists what this build actually serves, which is now
            // all of it.
            b"HELP" => {
                let lines: [&str; 13] = [
                    "PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "CHANNELS [<pattern>]",
                    "    Return the currently active channels matching a <pattern> (default: '*').",
                    "NUMPAT",
                    "    Return number of subscriptions to patterns.",
                    "NUMSUB [<channel> ...]",
                    "    Return the number of subscribers for the specified channels, excluding",
                    "    pattern subscriptions(default: no channels).",
                    "SHARDCHANNELS [<pattern>]",
                    "    Return the currently active shard level channels matching a <pattern> (default: '*').",
                    "SHARDNUMSUB [<shardchannel> ...]",
                    "    Return the number of subscribers for the specified shard level channel(s)",
                    "HELP",
                ];
                resp::array_header(out, lines.len() + 1);
                for l in lines {
                    resp::simple(out, l);
                }
                resp::simple(out, "    Prints this help.");
            }
            // Redis distinguishes the three, and echoes the subcommand with the
            // case the client sent. Matched verbatim: a client that greps for
            // one of these strings should not have to special-case us.
            b"NUMPAT" => resp::error(
                out,
                &arity::message(b"pubsub|numpat"),
            ),
            b"SHARDCHANNELS" | b"CHANNELS" => resp::error(
                out,
                &format!(
                    "ERR unknown subcommand or wrong number of arguments for '{}'. Try PUBSUB HELP.",
                    String::from_utf8_lossy(&args[1])
                ),
            ),
            _ => resp::error(out, &unknown_subcommand("PUBSUB", &args[1])),
        }
        self.flush(fd);
    }

    /// The tenant scope prefix (`{tenant}:`) for this connection, or `None` when
    /// no scoping applies (no auth configured, or an exempt/service role). Pub/sub
    /// channels are scoped by the same prefix as keys, so one tenant's
    /// SUBSCRIBE/PUBLISH cannot reach another's: the isolation keys already have.
    fn conn_prefix(&self, fd: RawFd) -> Option<Vec<u8>> {
        if self.auth.is_none() {
            return None;
        }
        let c = self.conns.get(&fd)?;
        if c.authed && !c.exempt {
            let mut p = Vec::with_capacity(c.tenant.len() + 1);
            p.extend_from_slice(c.tenant.as_bytes());
            p.push(b':');
            Some(p)
        } else {
            None // no auth on this conn, or an exempt role: raw (unscoped) namespace
        }
    }

    /// Scope a client-supplied channel/pattern to this connection's tenant
    /// namespace (a no-op for exempt/no-auth connections).
    fn scope_name(&self, fd: RawFd, raw: &[u8]) -> Vec<u8> {
        match self.conn_prefix(fd) {
            Some(mut p) => {
                p.extend_from_slice(raw);
                p
            }
            None => raw.to_vec(),
        }
    }

    /// Whether `target` is visible to `caller` under its tenant scope. A
    /// scoped caller sees only authenticated, non-exempt connections of its own
    /// tenant; no auth or an exempt caller sees every connection.
    fn client_in_scope(&self, caller: RawFd, target: &Conn) -> bool {
        if self.auth.is_none() {
            return true;
        }
        match self.conns.get(&caller) {
            Some(c) if c.authed && !c.exempt => {
                target.authed && !target.exempt && target.tenant == c.tenant
            }
            _ => true,
        }
    }

    /// Enforce the keyspace ACL and rewrite each key to `{tenant}:{key}` for a
    /// non-exempt authenticated role. Exempt roles (service_role,
    /// per `supatype_mask.exempt_roles`) bypass both. Returns the denial kind on
    /// the first key the role may not touch.
    fn apply_auth(
        &self,
        fd: RawFd,
        cmd: &[u8],
        key_idxs: &[usize],
        eff: &mut [Vec<u8>],
    ) -> Result<(), Deny> {
        let cfg = self.auth.as_ref().unwrap();
        // The dispatch gate has refused every connection that has not logged in.
        let conn = &self.conns[&fd];
        if conn.exempt {
            return Ok(()); // service_role / superuser: no scope, no ACL
        }
        let rules = cfg.acl.get(&conn.role);
        let write = is_write_cmd(cmd);
        for &i in key_idxs {
            let key = &eff[i];
            let ok = rules.map_or(false, |rs| {
                rs.iter().any(|r| {
                    key.starts_with(&r.prefix) && if write { r.can_write } else { r.can_read }
                })
            });
            if !ok {
                return Err(if cmd == b"GET" { Deny::Nil } else { Deny::Perm });
            }
            let mut scoped = Vec::with_capacity(conn.tenant.len() + 1 + key.len());
            scoped.extend_from_slice(conn.tenant.as_bytes());
            scoped.push(b':');
            scoped.extend_from_slice(key);
            eff[i] = scoped;
        }
        Ok(())
    }

    fn flush(&mut self, fd: RawFd) {
        if self.conns.get(&fd).map(|c| c.tls.is_some()).unwrap_or(false) {
            self.flush_tls(fd);
            return;
        }
        let c = match self.conns.get_mut(&fd) {
            Some(c) => c,
            None => return,
        };
        // Hold the reply while a durable write is still waiting to commit.
        if !c.ack.is_empty() {
            return;
        }
        while c.wpos < c.wbuf.len() {
            let slice = &c.wbuf[c.wpos..];
            let w = unsafe {
                libc::write(fd, slice.as_ptr() as *const libc::c_void, slice.len())
            };
            if w > 0 {
                c.wpos += w as usize;
            } else if w < 0 {
                let e = io::Error::last_os_error();
                match e.raw_os_error() {
                    Some(libc::EAGAIN) => {
                        if !c.want_write {
                            set_interest(&self.registry, fd, true);
                            c.want_write = true;
                        }
                        return;
                    }
                    Some(libc::EINTR) => continue,
                    _ => {
                        self.close(fd);
                        return;
                    }
                }
            }
        }
        // fully drained
        c.wbuf.clear();
        c.wpos = 0;
        if c.want_write {
            set_interest(&self.registry, fd, false);
            c.want_write = false;
        }
        if c.closing {
            self.close(fd);
        }
    }

    /// TLS write path: feed pending plaintext (`wbuf`) into the TLS session, then
    /// drain the resulting ciphertext to the socket. Also drives handshake writes
    /// (when `wbuf` is empty but the session `wants_write`).
    fn flush_tls(&mut self, fd: RawFd) {
        enum Act {
            None,
            WantWrite,
            Done,
            Close,
        }
        let act = {
            let c = match self.conns.get_mut(&fd) {
                Some(c) => c,
                None => return,
            };
            if !c.ack.is_empty() {
                return; // hold reply until its durable write commits
            }
            let tls = c.tls.as_mut().unwrap();
            let mut sock = FdIo(fd);
            // Until both are empty or the socket is full. The session takes only
            // 64 KiB of plaintext at a time, and the poller is edge-triggered:
            // stopping while the socket still has room waits for a writable
            // event that never comes.
            let mut act = Act::None;
            while matches!(act, Act::None) {
                // Feed not-yet-encrypted plaintext into the session (in-memory).
                if c.wpos < c.wbuf.len() {
                    if let Ok(n) = tls.writer().write(&c.wbuf[c.wpos..]) {
                        c.wpos += n;
                    }
                }
                if !tls.wants_write() {
                    act = if c.wpos >= c.wbuf.len() {
                        c.wbuf.clear();
                        c.wpos = 0;
                        Act::Done
                    } else {
                        // Mid-handshake: the client's next message resumes this.
                        Act::WantWrite
                    };
                    break;
                }
                // Drain ciphertext (handshake and/or app data) to the socket.
                match tls.write_tls(&mut sock) {
                    Ok(0) => act = Act::WantWrite,
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => act = Act::WantWrite,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => act = Act::Close,
                }
            }
            act
        };
        match act {
            Act::WantWrite => {
                if self.conns.get(&fd).map(|c| !c.want_write).unwrap_or(false) {
                    set_interest(&self.registry, fd, true);
                    if let Some(c) = self.conns.get_mut(&fd) {
                        c.want_write = true;
                    }
                }
            }
            Act::Done => {
                let (ww, closing) = self
                    .conns
                    .get(&fd)
                    .map(|c| (c.want_write, c.closing))
                    .unwrap_or((false, false));
                if ww {
                    set_interest(&self.registry, fd, false);
                    if let Some(c) = self.conns.get_mut(&fd) {
                        c.want_write = false;
                    }
                }
                if closing {
                    self.close(fd);
                }
            }
            Act::Close => self.close(fd),
            Act::None => {}
        }
    }

    fn close(&mut self, fd: RawFd) {
        self.unsubscribe_all(fd);
        // Drop this fd from the client-side-caching tracking table (and the BCAST
        // set) so a future connection reusing the fd never inherits a stale
        // invalidation target.
        if !self.tracked.is_empty() {
            self.untrack_fd(fd);
        }
        self.bcast_subs.remove(&fd);
        if self.conns.get(&fd).map(|c| c.track.on).unwrap_or(false) {
            if let Some(bus) = &self.bus {
                bus.tracker_remove();
            }
        }
        // Deregister before closing: the fd must still be valid for deregister.
        let _ = self.registry.deregister(&mut SourceFd(&fd));
        unsafe { libc::close(fd) };
        if let Some(c) = self.conns.remove(&fd) {
            self.client_fds.remove(&c.id);
        }
    }

    /// Drop this fd from every channel, pattern and shard channel it holds,
    /// keeping the reverse indexes and the shared-memory Bus routing table in
    /// step. Shared by `close` and `RESET`: the Bus bookkeeping here is the
    /// easiest thing in this file to leak, and one copy of it cannot drift.
    fn unsubscribe_all(&mut self, fd: RawFd) {
        // Take the subscription sets out so we can mutate the reverse indexes and
        // the Bus without holding a borrow on self.conns.
        let (subs, psubs) = match self.conns.get_mut(&fd) {
            Some(c) => (std::mem::take(&mut c.subs), std::mem::take(&mut c.psubs)),
            None => (HashSet::new(), HashSet::new()),
        };
        for ch in &subs {
            if let Some(set) = self.channels.get_mut(ch) {
                if set.remove(&fd) {
                    if let Some(bus) = &self.bus {
                        bus.unsubscribe(self.worker_id, ch, false);
                    }
                }
                if set.is_empty() {
                    self.channels.remove(ch);
                }
            }
        }
        for pat in &psubs {
            if let Some(set) = self.patterns.get_mut(pat) {
                if set.remove(&fd) {
                    if let Some(bus) = &self.bus {
                        bus.unsubscribe(self.worker_id, pat, true);
                    }
                }
                if set.is_empty() {
                    self.patterns.remove(pat);
                }
            }
        }
        let ssubs = match self.conns.get_mut(&fd) {
            Some(c) => std::mem::take(&mut c.ssubs),
            None => HashSet::new(),
        };
        for ch in &ssubs {
            if let Some(set) = self.shard_channels.get_mut(ch) {
                set.remove(&fd);
                if set.is_empty() {
                    self.shard_channels.remove(ch);
                }
            }
        }
    }
}

#[inline]
fn itoa(n: i64) -> Vec<u8> {
    n.to_string().into_bytes()
}

/// Strip a tenant scope prefix from a channel/pattern for a client-facing frame.
/// `None` prefix (exempt / no-auth) or a non-matching name is returned as-is.
/// Whether a BCAST tracker with these (scoped) prefixes should be told about a
/// change to `key`. No prefixes means "the whole keyspace" (Valkey's default).
fn bcast_matches(prefixes: &[Vec<u8>], key: &[u8]) -> bool {
    prefixes.is_empty() || prefixes.iter().any(|p| key.starts_with(p))
}

fn strip_scope<'a>(name: &'a [u8], prefix: &Option<Vec<u8>>) -> &'a [u8] {
    match prefix {
        Some(p) if name.starts_with(p) => &name[p.len()..],
        _ => name,
    }
}

/// Number of keys under a tenant scope prefix. Used by DBSIZE for a scoped
/// connection, which must not count keys outside its own namespace.
fn count_keys_with_prefix(store: &Store, prefix: &[u8]) -> i64 {
    let mut total = 0i64;
    let mut cursor = 0u64;
    loop {
        let (next, keys) = store.scan(cursor, 512);
        total += keys.iter().filter(|k| k.starts_with(prefix)).count() as i64;
        if next == 0 {
            return total;
        }
        cursor = next;
    }
}

/// How Redis names a command it refused in subscribe context: lowercase, and
/// `container|subcommand` for the commands that take one (`client|getname`,
/// `pubsub|numpat`). Verified against 7.0.15 -- a plain command is named alone.
fn refused_name(cmd: &[u8], args: &[Vec<u8>]) -> String {
    const CONTAINERS: &[&[u8]] = &[
        b"CLIENT", b"CLUSTER", b"COMMAND", b"CONFIG", b"DEBUG", b"MEMORY", b"OBJECT", b"PUBSUB",
    ];
    let base = String::from_utf8_lossy(cmd).to_lowercase();
    match args.get(1) {
        Some(sub) if CONTAINERS.contains(&cmd) => {
            format!("{base}|{}", String::from_utf8_lossy(sub).to_lowercase())
        }
        _ => base,
    }
}

/// Redis-style glob match (PSUBSCRIBE / KEYS semantics): `*` any run, `?` one
/// byte, `[...]` a class (ranges with `-`, negated with `^`), `\` escapes.
pub fn glob_match(mut p: &[u8], mut s: &[u8]) -> bool {
    while let Some(&pc) = p.first() {
        match pc {
            b'*' => {
                while p.first() == Some(&b'*') {
                    p = &p[1..];
                }
                if p.is_empty() {
                    return true;
                }
                loop {
                    if glob_match(p, s) {
                        return true;
                    }
                    if s.is_empty() {
                        return false;
                    }
                    s = &s[1..];
                }
            }
            b'?' => {
                if s.is_empty() {
                    return false;
                }
                s = &s[1..];
                p = &p[1..];
            }
            b'[' => {
                if s.is_empty() {
                    return false;
                }
                let sc = s[0];
                p = &p[1..];
                let negate = p.first() == Some(&b'^');
                if negate {
                    p = &p[1..];
                }
                let mut matched = false;
                while let Some(&c) = p.first() {
                    if c == b']' {
                        break;
                    }
                    if c == b'\\' && p.len() >= 2 {
                        if p[1] == sc {
                            matched = true;
                        }
                        p = &p[2..];
                    } else if p.len() >= 3 && p[1] == b'-' && p[2] != b']' {
                        let (lo, hi) = (c.min(p[2]), c.max(p[2]));
                        if sc >= lo && sc <= hi {
                            matched = true;
                        }
                        p = &p[3..];
                    } else {
                        if c == sc {
                            matched = true;
                        }
                        p = &p[1..];
                    }
                }
                if p.first() == Some(&b']') {
                    p = &p[1..];
                }
                if matched == negate {
                    return false;
                }
                s = &s[1..];
            }
            b'\\' if p.len() >= 2 => {
                if s.is_empty() || s[0] != p[1] {
                    return false;
                }
                s = &s[1..];
                p = &p[2..];
            }
            c => {
                if s.is_empty() || s[0] != c {
                    return false;
                }
                s = &s[1..];
                p = &p[1..];
            }
        }
    }
    s.is_empty()
}

const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// Remaining TTL (micros) to re-apply so a read-modify-write of an aggregate
/// preserves the key's expiry; 0 (no expiry) stays 0.
fn remaining_ttl(exp: i64) -> i64 {
    if exp > 0 {
        (exp - now_micros()).max(1)
    } else {
        0
    }
}

/// A persistence record capturing a key's current stored state (its value,
/// kind and absolute expiry) or a tombstone if the key is gone. Called after a
/// TTL-only mutation (EXPIRE/PERSIST/GETEX) so the changed expiry is written
/// through to the durable tier instead of reverting to the last SET's TTL on
/// crash recovery; the enqueued record also carries the durable-tier ack.
fn stage_current_state(store: &Store, key: &[u8]) -> PendingWrite {
    match store.get_typed(key) {
        Some((kind, exp, blob)) => (key.to_vec(), blob.to_vec(), exp, kind as u8),
        None => (key.to_vec(), Vec::new(), DELETE_TOMBSTONE, b's'),
    }
}

/// Guard a string command: returns true if `key` is absent or holds a string;
/// otherwise writes `WRONGTYPE` and returns false. (A cached aggregate must not
/// be readable as a raw blob through `GET`/`INCR`/etc.)
/// Redis GETRANGE slice: inclusive `[start, end]`, negative indices count from
/// the end; out-of-range or start>end yields an empty slice.
/// xorshift64*: a tiny, dependency-free PRNG for the *RAND* commands, which
/// need no cryptographic quality. Seeded from the clock per call site.
fn rng_next(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *state = x;
    x.wrapping_mul(0x2545_F491_4F6C_DD1D)
}

fn rand_seed() -> u64 {
    ((now_micros() as u64) ^ 0x9E37_79B9_7F4A_7C15) | 1
}

/// Choose element indices for HRANDFIELD / ZRANDMEMBER. `count >= 0` yields at
/// most `count` distinct indices (a partial Fisher–Yates shuffle); `count < 0`
/// yields exactly `|count|` indices with repeats allowed. `n` must be > 0.
fn pick_indices(n: usize, count: i64, seed: u64) -> Vec<usize> {
    let mut st = seed;
    if count < 0 {
        let k = count.unsigned_abs() as usize;
        (0..k).map(|_| (rng_next(&mut st) as usize) % n).collect()
    } else {
        let k = (count as usize).min(n);
        let mut idx: Vec<usize> = (0..n).collect();
        for i in 0..k {
            let j = i + (rng_next(&mut st) as usize) % (n - i);
            idx.swap(i, j);
        }
        idx.truncate(k);
        idx
    }
}

/// Emit a member+score list. RESP2 is a flat array `[m, s, m, s, …]` with the
/// scores as bulk strings; RESP3 uses double replies (`,`) for the scores and,
/// when `nested` is set, wraps each element as a two-element `[member, double]`
/// array (the shape real clients decode into member→score maps). Callers pass
/// `nested = resp3 && withscores` for the ZRANGE/ZUNION family and
/// `resp3 && count_given` for ZPOPMIN/ZPOPMAX (Valkey only pairs the counted
/// form). The flat, non-scored case is left to the caller.
fn reply_scored(out: &mut Vec<u8>, items: &[(Vec<u8>, f64)], nested: bool, resp3: bool) {
    if nested {
        resp::array_header(out, items.len());
        for (m, s) in items {
            resp::array_header(out, 2);
            resp::bulk(out, m);
            resp::double(out, &aggr::fmt_score(*s), resp3);
        }
    } else {
        resp::array_header(out, items.len() * 2);
        for (m, s) in items {
            resp::bulk(out, m);
            resp::double(out, &aggr::fmt_score(*s), resp3);
        }
    }
}

fn substr(v: &[u8], start: i64, end: i64) -> &[u8] {
    let len = v.len() as i64;
    if len == 0 {
        return &[];
    }
    let mut s = if start < 0 { len + start } else { start };
    let mut e = if end < 0 { len + end } else { end };
    if s < 0 {
        s = 0;
    }
    if e >= len {
        e = len - 1;
    }
    if s > e || s >= len {
        return &[];
    }
    &v[s as usize..=e as usize]
}

fn check_string(store: &Store, key: &[u8], out: &mut Vec<u8>) -> bool {
    match store.get_typed(key) {
        Some((k, _, _)) if k != crate::store::KIND_STR => {
            resp::error(out, WRONGTYPE);
            false
        }
        _ => true,
    }
}

/// Load the hash at `key` (empty if absent). Returns None and writes `WRONGTYPE`
/// to `out` if the key holds a non-hash value.
fn load_hash(store: &Store, key: &[u8], out: &mut Vec<u8>) -> Option<(aggr::Hash, i64)> {
    match store.get_typed(key) {
        None => Some((aggr::Hash::new(), 0)),
        Some((KIND_HASH, exp, v)) => Some((aggr::Hash::decode(v), exp)),
        Some(_) => {
            resp::error(out, WRONGTYPE);
            None
        }
    }
}

/// Borrow the raw hash blob at `key` for an O(1)-average point read (HGET etc.)
/// without decoding every field. Outer `None` = WRONGTYPE (written to `out`);
/// inner `None` = key absent. The returned slice is the stored value verbatim,
/// consumed by `aggr::hash_probe`/`aggr::hash_count`.
fn hash_raw<'a>(store: &'a Store, key: &[u8], out: &mut Vec<u8>) -> Option<Option<&'a [u8]>> {
    match store.get_typed(key) {
        None => Some(None),
        Some((KIND_HASH, _, v)) => Some(Some(v)),
        Some(_) => {
            resp::error(out, WRONGTYPE);
            None
        }
    }
}

/// Borrow the raw list blob at `key` for O(1) index/length reads (LLEN/LINDEX/
/// LRANGE) without decoding every element. Outer `None` = WRONGTYPE (written to
/// `out`); inner `None` = key absent. Consumed by `aggr::list_len`/`list_get`.
fn list_raw<'a>(store: &'a Store, key: &[u8], out: &mut Vec<u8>) -> Option<Option<&'a [u8]>> {
    match store.get_typed(key) {
        None => Some(None),
        Some((KIND_LIST, _, v)) => Some(Some(v)),
        Some(_) => {
            resp::error(out, WRONGTYPE);
            None
        }
    }
}

/// Load the list at `key` (empty if absent). Returns None and writes `WRONGTYPE`
/// to `out` if the key holds a non-list value.
fn load_list(store: &Store, key: &[u8], out: &mut Vec<u8>) -> Option<(aggr::List, i64)> {
    match store.get_typed(key) {
        None => Some((aggr::List::new(), 0)),
        Some((KIND_LIST, exp, v)) => Some((aggr::List::decode(v), exp)),
        Some(_) => {
            resp::error(out, WRONGTYPE);
            None
        }
    }
}

/// Store a list back, or delete the key if it became empty (Redis semantics).
#[must_use]
fn save_list(store: &Store, key: &[u8], l: &aggr::List, exp: i64, out: &mut Vec<u8>) -> bool {
    if l.is_empty() {
        store.del(key);
        return true;
    }
    wrote(out, store.set_typed(key, &l.encode(), remaining_ttl(exp), KIND_LIST))
}

/// Borrow the raw zset blob at `key` for sub-linear reads (ZSCORE/ZRANK/ZRANGE/
/// …) without decoding + re-sorting the whole set. Outer `None` = WRONGTYPE
/// (written to `out`); inner `None` = key absent. Consumed by the `aggr::zset_*`
/// raw readers.
fn zset_raw<'a>(store: &'a Store, key: &[u8], out: &mut Vec<u8>) -> Option<Option<&'a [u8]>> {
    match store.get_typed(key) {
        None => Some(None),
        Some((KIND_ZSET, _, v)) => Some(Some(v)),
        Some(_) => {
            resp::error(out, WRONGTYPE);
            None
        }
    }
}

/// Load the sorted set at `key` (empty if absent). Returns None and writes
/// `WRONGTYPE` to `out` if the key holds a non-zset value.
fn load_zset(store: &Store, key: &[u8], out: &mut Vec<u8>) -> Option<(aggr::ZSet, i64)> {
    match store.get_typed(key) {
        None => Some((aggr::ZSet::new(), 0)),
        Some((KIND_ZSET, exp, v)) => Some((aggr::ZSet::decode(v), exp)),
        Some(_) => {
            resp::error(out, WRONGTYPE);
            None
        }
    }
}

/// Store a sorted set back, or delete the key if it became empty.
#[must_use]
fn save_zset(store: &Store, key: &[u8], z: &aggr::ZSet, exp: i64, out: &mut Vec<u8>) -> bool {
    if z.is_empty() {
        store.del(key);
        return true;
    }
    wrote(out, store.set_typed(key, &z.encode(), remaining_ttl(exp), KIND_ZSET))
}

/// Borrow the raw set blob at `key` for O(1) SISMEMBER/SCARD off the stored
/// value. Outer `None` = WRONGTYPE (written to `out`); inner `None` = key absent.
fn set_raw<'a>(store: &'a Store, key: &[u8], out: &mut Vec<u8>) -> Option<Option<&'a [u8]>> {
    match store.get_typed(key) {
        None => Some(None),
        Some((KIND_SET, _, v)) => Some(Some(v)),
        Some(_) => {
            resp::error(out, WRONGTYPE);
            None
        }
    }
}

/// Load the set at `key` (empty if absent). Returns None and writes `WRONGTYPE`
/// if the key holds a non-set value.
fn load_set(store: &Store, key: &[u8], out: &mut Vec<u8>) -> Option<(aggr::Set, i64)> {
    match store.get_typed(key) {
        None => Some((aggr::Set::new(), 0)),
        Some((KIND_SET, exp, v)) => Some((aggr::Set::decode(v), exp)),
        Some(_) => {
            resp::error(out, WRONGTYPE);
            None
        }
    }
}

/// Store a set back, or delete the key if it became empty (Redis semantics).
#[must_use]
fn save_set(store: &Store, key: &[u8], s: &aggr::Set, exp: i64, out: &mut Vec<u8>) -> bool {
    if s.is_empty() {
        store.del(key);
        return true;
    }
    wrote(out, store.set_typed(key, &s.encode(), remaining_ttl(exp), KIND_SET))
}

/// Parse the trailing options of an H/S/ZSCAN (`[MATCH p] [COUNT n] [NOVALUES]`)
/// starting at argument `start`. Returns the MATCH pattern (if any) and whether
/// NOVALUES was given (only meaningful, and only accepted, for HSCAN). COUNT is
/// a hint we ignore, but is consumed so it isn't mistaken for a pattern.
fn scan_opts(args: &[Vec<u8>], start: usize, allow_novalues: bool) -> (Option<Vec<u8>>, bool) {
    let mut pattern = None;
    let mut novalues = false;
    let mut i = start;
    while i < args.len() {
        match args[i].to_ascii_uppercase().as_slice() {
            b"MATCH" if i + 1 < args.len() => {
                pattern = Some(args[i + 1].clone());
                i += 2;
            }
            b"COUNT" if i + 1 < args.len() => i += 2,
            b"NOVALUES" if allow_novalues => {
                novalues = true;
                i += 1;
            }
            _ => i += 1,
        }
    }
    (pattern, novalues)
}

/// Union / intersection / difference of the given sets, selected by the command
/// name (the plain and *STORE variants share this). INTER/DIFF are computed
/// relative to the first set; an empty input yields an empty result.
fn set_combine(cmd: &[u8], sets: &[aggr::Set]) -> Vec<Vec<u8>> {
    if cmd == b"SUNION" || cmd == b"SUNIONSTORE" {
        let mut r = aggr::Set::new();
        for s in sets {
            for m in &s.members {
                r.add(m);
            }
        }
        return r.members;
    }
    if sets.is_empty() {
        return Vec::new();
    }
    let inter = cmd == b"SINTER" || cmd == b"SINTERSTORE";
    let mut r = Vec::new();
    'outer: for m in &sets[0].members {
        for s in &sets[1..] {
            // INTER keeps members present in every set; DIFF keeps members in
            // none of the rest.
            if s.contains(m) != inter {
                continue 'outer;
            }
        }
        r.push(m.clone());
    }
    r
}

/// AGGREGATE mode for the zset union/intersection commands.
#[derive(Clone, Copy)]
enum Agg {
    Sum,
    Min,
    Max,
}

fn agg_combine(agg: Agg, a: f64, b: f64) -> f64 {
    match agg {
        Agg::Sum => a + b,
        Agg::Min => a.min(b),
        Agg::Max => a.max(b),
    }
}

/// Weighted union / intersection / difference of sorted sets, returned in
/// (score, member) order. `op` is b"UNION" | b"INTER" | b"DIFF" (DIFF ignores
/// weights and aggregate: it keeps first-set members absent from the rest, with
/// their original scores).
fn zset_setop(op: &[u8], sets: &[(aggr::ZSet, f64)], agg: Agg) -> Vec<(Vec<u8>, f64)> {
    let mut result: Vec<(Vec<u8>, f64)> = if op == b"DIFF" {
        if sets.is_empty() {
            return Vec::new();
        }
        let mut r = Vec::new();
        'outer: for (m, s) in &sets[0].0.members {
            for (other, _) in &sets[1..] {
                if other.score(m).is_some() {
                    continue 'outer;
                }
            }
            r.push((m.clone(), *s));
        }
        r
    } else {
        use std::collections::HashMap;
        let mut acc: HashMap<Vec<u8>, f64> = HashMap::new();
        let mut counts: HashMap<Vec<u8>, usize> = HashMap::new();
        for (z, w) in sets {
            for (m, s) in &z.members {
                let val = s * w;
                acc.entry(m.clone())
                    .and_modify(|e| *e = agg_combine(agg, *e, val))
                    .or_insert(val);
                *counts.entry(m.clone()).or_insert(0) += 1;
            }
        }
        let n = sets.len();
        let inter = op == b"INTER";
        acc.into_iter()
            .filter(|(m, _)| !inter || counts.get(m).copied().unwrap_or(0) == n)
            .collect()
    };
    result.sort_by(|a, b| {
        a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0))
    });
    result
}

/// A ZRANGEBYLEX / ZLEXCOUNT bound: `-`, `+`, `[member` (inclusive) or
/// `(member` (exclusive).
enum LexBound {
    NegInf,
    PosInf,
    Incl(Vec<u8>),
    Excl(Vec<u8>),
}

fn parse_lex(b: &[u8]) -> Option<LexBound> {
    match b.first()? {
        b'-' if b.len() == 1 => Some(LexBound::NegInf),
        b'+' if b.len() == 1 => Some(LexBound::PosInf),
        b'[' => Some(LexBound::Incl(b[1..].to_vec())),
        b'(' => Some(LexBound::Excl(b[1..].to_vec())),
        _ => None,
    }
}

fn lex_ge(m: &[u8], lo: &LexBound) -> bool {
    match lo {
        LexBound::NegInf => true,
        LexBound::PosInf => false,
        LexBound::Incl(x) => m >= x.as_slice(),
        LexBound::Excl(x) => m > x.as_slice(),
    }
}

fn lex_le(m: &[u8], hi: &LexBound) -> bool {
    match hi {
        LexBound::PosInf => true,
        LexBound::NegInf => false,
        LexBound::Incl(x) => m <= x.as_slice(),
        LexBound::Excl(x) => m < x.as_slice(),
    }
}

/// Which argument positions of a command are keys (for ACL + tenant scoping).
/// Takes the full argv because some commands (the `numkeys`-prefixed set/zset
/// operations) only know which positions are keys after reading a count arg.
fn key_indices(cmd: &[u8], args: &[Vec<u8>]) -> Vec<usize> {
    let nargs = args.len();
    // `CMD numkeys key… [options]`: the keys are the `numkeys` args after the
    // count. Used by ZUNIONSTORE/ZINTERSTORE/ZDIFFSTORE/ZUNION/ZINTER/ZDIFF/
    // ZMPOP/SINTERCARD; `dst_first` also scopes the destination at arg 1.
    let numkeyed = |count_pos: usize, dst_first: bool| -> Vec<usize> {
        let n: usize = args
            .get(count_pos)
            .and_then(|a| resp::arg_uint(a))
            .unwrap_or(0);
        let mut v = Vec::new();
        if dst_first {
            v.push(1);
        }
        let first_key = count_pos + 1;
        for i in first_key..(first_key + n).min(nargs) {
            v.push(i);
        }
        v
    };
    match cmd {
        b"GET" | b"SET" | b"SETNX" | b"GETSET" | b"INCR" | b"DECR" | b"INCRBY" | b"DECRBY"
        | b"TTL" | b"PTTL" | b"EXPIRE" | b"PEXPIRE" | b"EXPIREAT" | b"PEXPIREAT" | b"PERSIST"
        | b"TYPE" | b"STRLEN" | b"APPEND" | b"GETDEL" | b"SETEX" | b"PSETEX" | b"GETEX"
        | b"GETRANGE" | b"SETRANGE" | b"INCRBYFLOAT" | b"EXPIRETIME" | b"PEXPIRETIME"
        // bitmaps: a string addressed by bit, so the key is the first argument
        | b"SETBIT" | b"GETBIT" | b"BITCOUNT" | b"BITPOS" | b"BITFIELD" | b"BITFIELD_RO"
        // hashes + lists: the key is always the first argument
        | b"HSET" | b"HMSET" | b"HSETNX" | b"HGET" | b"HMGET" | b"HDEL" | b"HGETALL"
        | b"HKEYS" | b"HVALS" | b"HLEN" | b"HEXISTS" | b"HSTRLEN" | b"HINCRBY"
        | b"HINCRBYFLOAT" | b"HRANDFIELD"
        | b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP" | b"RPOP" | b"LLEN"
        | b"LINDEX" | b"LRANGE" | b"LSET" | b"LTRIM" | b"LINSERT" | b"LREM" | b"LPOS"
        | b"ZADD" | b"ZSCORE" | b"ZMSCORE" | b"ZCARD" | b"ZREM" | b"ZINCRBY"
        | b"ZRANK" | b"ZREVRANK" | b"ZRANGE" | b"ZREVRANGE" | b"ZRANGEBYSCORE"
        | b"ZREVRANGEBYSCORE" | b"ZCOUNT" | b"ZPOPMIN" | b"ZPOPMAX" | b"ZRANDMEMBER"
        | b"ZRANGEBYLEX" | b"ZREVRANGEBYLEX" | b"ZLEXCOUNT"
        // sets: the key is always the first argument
        | b"SADD" | b"SREM" | b"SCARD" | b"SISMEMBER" | b"SMISMEMBER" | b"SMEMBERS"
        | b"SPOP" | b"SRANDMEMBER"
        // container scans: the key is the first argument
        | b"HSCAN" | b"SSCAN" | b"ZSCAN"
        | b"BF.RESERVE" | b"BF.ADD" | b"BF.MADD" | b"BF.INSERT" | b"BF.EXISTS"
        | b"BF.MEXISTS" | b"BF.INFO" | b"BF.CARD" | b"BF.SCANDUMP" | b"BF.LOADCHUNK"
        | b"CF.RESERVE" | b"CF.ADD" | b"CF.ADDNX" | b"CF.INSERT" | b"CF.INSERTNX"
        | b"CF.EXISTS" | b"CF.MEXISTS" | b"CF.DEL" | b"CF.COUNT" | b"CF.INFO"
        | b"CF.SCANDUMP" | b"CF.LOADCHUNK" => {
            if nargs > 1 {
                vec![1]
            } else {
                vec![]
            }
        }
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" | b"TOUCH" => (1..nargs).collect(),
        // MSET/MSETNX interleave key value key value …: scope every key slot.
        b"MSET" | b"MSETNX" => (1..nargs).step_by(2).collect(),
        // RENAME/COPY/LMOVE/RPOPLPUSH/SMOVE take a source and destination key.
        b"RENAME" | b"RENAMENX" | b"COPY" | b"LMOVE" | b"RPOPLPUSH" | b"SMOVE" => {
            if nargs > 2 {
                vec![1, 2]
            } else {
                vec![]
            }
        }
        // Set operations: every argument is a key (dst + sources for the STORE
        // variants; all operands otherwise).
        b"SUNION" | b"SINTER" | b"SDIFF" | b"SUNIONSTORE" | b"SINTERSTORE" | b"SDIFFSTORE" => {
            (1..nargs).collect()
        }
        // OBJECT <SUBCOMMAND> key, MEMORY USAGE key and DEBUG OBJECT key: the
        // key is the third argument when the subcommand takes one.
        b"OBJECT" => {
            if nargs > 2 {
                vec![2]
            } else {
                vec![]
            }
        }
        b"MEMORY" => {
            if args.get(1).is_some_and(|a| a.eq_ignore_ascii_case(b"USAGE")) && nargs > 2 {
                vec![2]
            } else {
                vec![]
            }
        }
        b"DEBUG" => {
            if args.get(1).is_some_and(|a| a.eq_ignore_ascii_case(b"OBJECT")) && nargs > 2 {
                vec![2]
            } else {
                vec![]
            }
        }
        // BITOP op dst src …: every argument from 2 on is a key.
        b"BITOP" => (2..nargs).collect(),
        // ZRANGESTORE dst src …: destination and source keys.
        b"ZRANGESTORE" => {
            if nargs > 2 {
                vec![1, 2]
            } else {
                vec![]
            }
        }
        // `dst numkeys key…`: destination at arg 1, then `numkeys` source keys.
        b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE" => numkeyed(2, true),
        // `numkeys key…`: no destination.
        b"ZUNION" | b"ZINTER" | b"ZDIFF" | b"ZMPOP" | b"SINTERCARD" => numkeyed(1, false),
        _ => vec![],
    }
}

/// Commands that write (need `can_write` in the ACL).
fn is_write_cmd(cmd: &[u8]) -> bool {
    matches!(
        cmd,
        b"SET" | b"SETNX"
            | b"GETSET"
            | b"INCR"
            | b"DECR"
            | b"INCRBY"
            | b"DECRBY"
            | b"DEL"
            | b"UNLINK"
            | b"EXPIRE"
            | b"PEXPIRE"
            | b"EXPIREAT"
            | b"PEXPIREAT"
            | b"PERSIST"
            | b"APPEND"
            | b"GETDEL"
            | b"MSET"
            | b"MSETNX"
            | b"SETEX"
            | b"PSETEX"
            | b"GETEX"
            | b"SETRANGE"
            | b"INCRBYFLOAT"
            // bitmap mutations. BITFIELD counts even when every operation in it
            // is a GET -- which is exactly why BITFIELD_RO exists and is absent
            // from this list.
            | b"SETBIT"
            | b"BITOP"
            | b"BITFIELD"
            | b"RENAME"
            | b"RENAMENX"
            | b"COPY"
            | b"FLUSHALL"
            | b"FLUSHDB"
            // hash mutations
            | b"HSET"
            | b"HMSET"
            | b"HSETNX"
            | b"HDEL"
            | b"HINCRBY"
            | b"HINCRBYFLOAT"
            // list mutations
            | b"LPUSH"
            | b"RPUSH"
            | b"LPUSHX"
            | b"RPUSHX"
            | b"LPOP"
            | b"RPOP"
            | b"LSET"
            | b"LTRIM"
            | b"LINSERT"
            | b"LREM"
            | b"LMOVE"
            | b"RPOPLPUSH"
            // zset mutations
            | b"ZADD"
            | b"ZREM"
            | b"ZINCRBY"
            | b"ZPOPMIN"
            | b"ZPOPMAX"
            | b"ZUNIONSTORE"
            | b"ZINTERSTORE"
            | b"ZDIFFSTORE"
            | b"ZRANGESTORE"
            | b"ZMPOP"
            // set mutations
            | b"SADD"
            | b"SREM"
            | b"SPOP"
            | b"SMOVE"
            | b"SUNIONSTORE"
            | b"SINTERSTORE"
            | b"SDIFFSTORE"
            | b"BF.RESERVE"
            | b"BF.ADD"
            | b"BF.MADD"
            | b"BF.INSERT"
            | b"BF.LOADCHUNK"
            | b"CF.RESERVE"
            | b"CF.ADD"
            | b"CF.ADDNX"
            | b"CF.INSERT"
            | b"CF.INSERTNX"
            | b"CF.DEL"
            | b"CF.LOADCHUNK"
    )
}

/// Refuse a write whose *result* would be larger than the store could ever hold,
/// before the value is built rather than after.
///
/// `SETBIT`, `SETRANGE` and `BITFIELD` are the three commands whose arguments
/// say nothing about how many bytes they produce: an offset is a handful of
/// characters and the value it implies is `offset/8` bytes of mostly zeros. Left
/// unchecked, a 25-byte `SETBIT k 4294967295 1` allocates and zeroes 512 MiB on
/// the event loop, blocks every other connection on the worker for seconds
/// (measured: 4.2 s, and an unrelated PING going from 6 ms to 4156 ms), and is
/// then refused by the arena anyway: a ~20-million-fold amplification from one
/// small command, repeatable, and fatal in a background worker where the OOM
/// killer takes the whole cluster with it.
///
/// The reply is the same `OOM` the allocator would have produced, so this
/// changes nothing a client can observe except how long it waits for it.
#[must_use]
fn fits_arena(store: &Store, needed: u64, out: &mut Vec<u8>) -> bool {
    if needed > store.max_storable_bytes() as u64 {
        resp::error(out, OOM_ERR);
        return false;
    }
    true
}

/// Bitmap mutations. Called out from the other string writes only for the ring
/// pre-flight, which cannot size them from their arguments; they persist as
/// ordinary strings like `APPEND` and `SETRANGE` do.
fn is_bitmap_write(cmd: &[u8]) -> bool {
    matches!(cmd, b"SETBIT" | b"BITOP" | b"BITFIELD")
}

/// Aggregate (hash/list/zset) mutations: their whole blob is persisted from the
/// final store state after dispatch (durable aggregates).
fn is_aggregate_write(cmd: &[u8]) -> bool {
    matches!(
        cmd,
        b"HSET" | b"HMSET" | b"HSETNX" | b"HDEL" | b"HINCRBY" | b"HINCRBYFLOAT"
            | b"LPUSH" | b"RPUSH" | b"LPUSHX" | b"RPUSHX" | b"LPOP" | b"RPOP" | b"LSET" | b"LTRIM"
            | b"LINSERT" | b"LREM"
            | b"ZADD" | b"ZREM" | b"ZINCRBY" | b"ZPOPMIN" | b"ZPOPMAX"
            // *STORE persists its destination (arg 1); ZMPOP/ZRANGESTORE stage manually
            | b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE"
            // sets: SMOVE stages both keys manually, so it is not auto-staged here
            | b"SADD" | b"SREM" | b"SPOP" | b"SUNIONSTORE" | b"SINTERSTORE" | b"SDIFFSTORE"
            | b"BF.RESERVE" | b"BF.ADD" | b"BF.MADD" | b"BF.INSERT" | b"BF.LOADCHUNK"
            | b"CF.RESERVE" | b"CF.ADD" | b"CF.ADDNX" | b"CF.INSERT" | b"CF.INSERTNX"
            | b"CF.DEL" | b"CF.LOADCHUNK"
    )
}

/// Hand a write to the commit batcher for logged tiers. Ephemeral writes
/// stay shmem-authoritative and never touch disk.
#[inline]
fn durable_log(batcher: &Option<Arc<Batcher>>, tier: Tier, key: &[u8], val: &[u8]) {
    if let Some(b) = batcher {
        if tier != Tier::Ephemeral {
            let mut rec = Vec::with_capacity(key.len() + val.len() + 1);
            rec.extend_from_slice(key);
            rec.push(b'=');
            rec.extend_from_slice(val);
            b.commit(tier, &rec);
        }
    }
}

// ---- TLS ----------------------------------------------------------------

/// A `Read`/`Write` adapter over a raw non-blocking fd for `rustls`' buffered
/// `read_tls`/`write_tls`. `EAGAIN` surfaces as `WouldBlock`, which rustls
/// handles by processing whatever it already has.
struct FdIo(RawFd);

impl Read for FdIo {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let r = unsafe { libc::read(self.0, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
        if r >= 0 {
            Ok(r as usize)
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

impl Write for FdIo {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let w = unsafe { libc::write(self.0, buf.as_ptr() as *const libc::c_void, buf.len()) };
        if w >= 0 {
            Ok(w as usize)
        } else {
            Err(io::Error::last_os_error())
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Build a rustls server config from PEM cert + key files (TLS). Accepts a
/// PKCS#8, RSA, or SEC1/EC private key. Used by the extension when both
/// `pg_keyspace.tls_cert_file` and `pg_keyspace.tls_key_file` are set.
pub fn load_tls_config(cert_path: &str, key_path: &str) -> io::Result<Arc<rustls::ServerConfig>> {
    use std::fs::File;
    use std::io::BufReader;

    let mut cert_rd = BufReader::new(File::open(cert_path)?);
    let certs: Vec<rustls::Certificate> = rustls_pemfile::certs(&mut cert_rd)?
        .into_iter()
        .map(rustls::Certificate)
        .collect();
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("no certificates in {cert_path}"),
        ));
    }

    let key = {
        let der = {
            let mut rd = BufReader::new(File::open(key_path)?);
            let mut k = rustls_pemfile::pkcs8_private_keys(&mut rd)?;
            if k.is_empty() {
                let mut rd = BufReader::new(File::open(key_path)?);
                k = rustls_pemfile::rsa_private_keys(&mut rd)?;
            }
            if k.is_empty() {
                let mut rd = BufReader::new(File::open(key_path)?);
                k = rustls_pemfile::ec_private_keys(&mut rd)?;
            }
            k.into_iter().next().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("no private key in {key_path}"),
                )
            })?
        };
        rustls::PrivateKey(der)
    };

    let config = rustls::ServerConfig::builder()
        .with_safe_defaults()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(Arc::new(config))
}

// ---- socket / poller helpers --------------------------------------------

fn listen(addr: &str, port: u16) -> io::Result<RawFd> {
    let ip = ipv4_addr(addr)?;
    unsafe {
        // SOCK_NONBLOCK on socket() is a Linux extension; create the socket and
        // set O_NONBLOCK portably instead (macOS has no SOCK_NONBLOCK).
        let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        set_nonblocking(fd);
        let one: libc::c_int = 1;
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as u32,
        );
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_REUSEPORT,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as u32,
        );
        let mut sa: libc::sockaddr_in = std::mem::zeroed();
        // sin_family is u16 on Linux, u8 on the BSDs/macOS, and `as _` picks the
        // right width from the field type. (macOS's extra sin_len stays 0, which
        // bind accepts.)
        sa.sin_family = libc::AF_INET as _;
        sa.sin_port = port.to_be();
        sa.sin_addr.s_addr = ip;
        if libc::bind(
            fd,
            &sa as *const _ as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_in>() as u32,
        ) != 0
        {
            let e = io::Error::last_os_error();
            libc::close(fd);
            return Err(e);
        }
        if libc::listen(fd, 1024) != 0 {
            let e = io::Error::last_os_error();
            libc::close(fd);
            return Err(e);
        }
        Ok(fd)
    }
}

/// Accept one connection, returning a non-blocking client fd (or <0 on EAGAIN /
/// error). Linux does this in one syscall (`accept4` + `SOCK_NONBLOCK`); macOS
/// has no `accept4`, so accept then set O_NONBLOCK.
fn accept_nonblocking(listen_fd: RawFd) -> RawFd {
    #[cfg(target_os = "linux")]
    unsafe {
        libc::accept4(
            listen_fd,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            libc::SOCK_NONBLOCK,
        )
    }
    #[cfg(not(target_os = "linux"))]
    unsafe {
        let fd = libc::accept(listen_fd, std::ptr::null_mut(), std::ptr::null_mut());
        if fd >= 0 {
            set_nonblocking(fd);
        }
        fd
    }
}

/// Set O_NONBLOCK on `fd` (portable; used where SOCK_NONBLOCK isn't available).
fn set_nonblocking(fd: RawFd) {
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL, 0);
        if flags >= 0 {
            libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
    }
}

/// An IPv4 dotted quad in network byte order, ready for `sin_addr`. Anything
/// else is refused: this used to read every unparseable part as 0, so `::1`,
/// `localhost` or a typo bound 0.0.0.0, which is the opposite of what an
/// operator narrowing the listen address asked for. The socket is AF_INET, so
/// IPv6 is not supported.
fn ipv4_addr(addr: &str) -> io::Result<u32> {
    let ip: std::net::Ipv4Addr = addr.trim().parse().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("'{addr}' is not an IPv4 address (only dotted quads such as 127.0.0.1 are supported)"),
        )
    })?;
    Ok(u32::from_ne_bytes(ip.octets()))
}

fn set_nodelay(fd: RawFd) {
    let one: libc::c_int = 1;
    unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as u32,
        );
    }
}

/// (Re)set a connection's readiness interest: always readable, plus writable
/// while its write buffer is backed up (`want_write`). Takes the registry by ref
/// so callers can invoke it while holding a `&mut` borrow of `conns`.
fn set_interest(registry: &Registry, fd: RawFd, want_write: bool) {
    let interest = if want_write {
        Interest::READABLE | Interest::WRITABLE
    } else {
        Interest::READABLE
    };
    let _ = registry.reregister(&mut SourceFd(&fd), Token(fd as usize), interest);
}

#[cfg(test)]
mod auth_tests {
    use super::*;

    fn cred(secret: &str) -> Cred {
        Cred { secret: secret.to_string(), role: "r".into(), tenant: "".into() }
    }

    #[test]
    fn plaintext_verify() {
        let c = cred("hunter2");
        assert!(c.verify(b"hunter2"));
        assert!(!c.verify(b"hunter3"));
        assert!(!c.verify(b"hunter2 "));
    }

    #[test]
    fn hashed_verify_roundtrip() {
        // build sha256$<salt>$<hash> exactly as supacache.set_credential does
        use sha2::{Digest, Sha256};
        let salt = [0xA1u8, 0xB2, 0xC3, 0xD4, 0xE5, 0xF6, 0x07, 0x18];
        let pass = b"correct horse battery staple";
        let mut h = Sha256::new();
        h.update(salt);
        h.update(pass);
        let digest = h.finalize();
        let salt_hex: String = salt.iter().map(|b| format!("{b:02x}")).collect();
        let hash_hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        let c = cred(&format!("sha256${salt_hex}${hash_hex}"));
        assert!(c.verify(pass));
        assert!(!c.verify(b"wrong"));
        assert!(!c.verify(b""));
    }

    #[test]
    fn ct_eq_basics() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"ab"));
        assert!(ct_eq(b"", b""));
    }

    // ---- pg_keyspace.password_file ----

    #[test]
    fn a_password_file_loses_one_trailing_newline_and_nothing_else() {
        assert_eq!(password_from_file(b"pw\n").as_deref(), Ok("pw"));
        assert_eq!(password_from_file(b"pw\r\n").as_deref(), Ok("pw"));
        assert_eq!(password_from_file(b"pw").as_deref(), Ok("pw"));
        assert_eq!(password_from_file(b"pw\n\n").as_deref(), Ok("pw\n"));
        assert_eq!(password_from_file(b" pw with spaces ").as_deref(), Ok(" pw with spaces "));
    }

    #[test]
    fn a_password_file_with_no_password_in_it_is_an_error() {
        for empty in [&b""[..], b"\n", b"\r\n", b"  \t\n"] {
            let got = password_from_file(empty);
            assert!(got.as_ref().is_err_and(|e| e.contains("holds no password")), "{empty:?}: {got:?}");
        }
        assert!(password_from_file(b"\xff\xfe\n").is_err(), "not UTF-8");
    }

    fn table_config() -> AuthConfig {
        let mut creds = HashMap::new();
        creds.insert(FILE_CRED_USER.to_string(), cred("old-password"));
        creds.insert("alice".to_string(), cred("alice-pw"));
        AuthConfig { creds, acl: HashMap::new(), exempt: HashSet::new() }
    }

    fn exempt() -> HashSet<String> {
        [FILE_CRED_ROLE.to_string()].into_iter().collect()
    }

    /// The file is the only source of the `supatype` password: whatever the
    /// table says for that user is replaced, and other credentials are kept.
    #[test]
    fn the_file_credential_replaces_the_tables_and_keeps_the_others() {
        let cfg = with_file_credential(Some(table_config()), exempt(), Some("new-password")).unwrap();
        let file = &cfg.creds[FILE_CRED_USER];
        assert!(file.verify(b"new-password"));
        assert!(!file.verify(b"old-password"), "the table's old password still works");
        assert_eq!((file.role.as_str(), file.tenant.as_str()), (FILE_CRED_ROLE, ""));
        assert!(cfg.creds["alice"].verify(b"alice-pw"));
    }

    /// A file that cannot be used leaves `supatype` with no password at all,
    /// not the last one the table held.
    #[test]
    fn an_unusable_file_takes_the_supatype_credential_away() {
        let cfg = with_file_credential(Some(table_config()), exempt(), None).unwrap();
        assert!(!cfg.creds.contains_key(FILE_CRED_USER));
        assert!(cfg.creds.contains_key("alice"));
        assert!(with_file_credential(None, exempt(), None).is_none());
    }

    /// With no table (extension not created yet) the file alone is enough.
    #[test]
    fn the_file_credential_needs_no_table() {
        let cfg = with_file_credential(None, exempt(), Some("pw")).unwrap();
        assert!(cfg.creds[FILE_CRED_USER].verify(b"pw"));
        assert!(cfg.exempt.contains(FILE_CRED_ROLE), "service_role must stay exempt");
    }

    #[test]
    fn malformed_hash_is_rejected() {
        assert!(!cred("sha256$nothex$deadbeef").verify(b"x"));
        assert!(!cred("sha256$").verify(b"x"));
        assert!(!cred("sha256$aa").verify(b"x")); // missing hash segment
    }

    #[test]
    fn glob_matches() {
        assert!(glob_match(b"*", b"anything"));
        assert!(glob_match(b"news.*", b"news.tech"));
        assert!(!glob_match(b"news.*", b"sports.x"));
        assert!(glob_match(b"h?llo", b"hello"));
        assert!(glob_match(b"h?llo", b"hallo"));
        assert!(!glob_match(b"h?llo", b"hllo")); // ? needs exactly one byte
        assert!(glob_match(b"h[ae]llo", b"hello"));
        assert!(glob_match(b"h[ae]llo", b"hallo"));
        assert!(!glob_match(b"h[ae]llo", b"hillo"));
        assert!(glob_match(b"h[a-c]t", b"hbt"));
        assert!(!glob_match(b"h[a-c]t", b"hdt"));
        assert!(glob_match(b"h[^x]t", b"hat"));
        assert!(!glob_match(b"h[^x]t", b"hxt"));
        assert!(glob_match(b"a\\*b", b"a*b")); // escaped star is literal
        assert!(!glob_match(b"a\\*b", b"axb"));
        assert!(glob_match(b"", b""));
        assert!(!glob_match(b"", b"x"));
        assert!(glob_match(b"*.*.*", b"a.b.c"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durability::Policy;
    use crate::store::Config;
    use std::io::{BufRead, BufReader};
    use std::net::TcpStream;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// A worker with persistence rings attached, driven from a client thread.
    ///
    /// Persistence is not reachable from the standalone daemon, so the
    /// per-key decisions (#164) would otherwise only be covered by the in-PG
    /// harnesses. The ring is an ordinary buffer here, exactly as `ring.rs`'s
    /// own tests use it; the worker runs on this thread so the raw pointer
    /// never crosses one, and the client runs on the spawned thread instead.
    struct Fixture {
        port: u16,
        _buf: Vec<u8>,
        cons: ring::Consumer,
        worker: Worker,
        /// Record kinds seen by the last drain, so a test can tell an inline
        /// staging from a by-reference one.
        kinds: Vec<u8>,
    }

    impl Fixture {
        fn new(tag: &str, policy: Option<Policy>, sync_ack: bool) -> Fixture {
            let seg = format!("pgks_t_{tag}_{}", std::process::id());
            let cfg = Config::for_capacity(1, 512, 64);
            let store = Arc::new(Store::create(&seg, &cfg).expect("shmem"));
            let mut buf = vec![0u8; ring::bytes_for(1 << 16)];
            let base = buf.as_mut_ptr();
            unsafe { ring::init(base, 1 << 16) };
            let prod = unsafe { ring::Producer::attach(base) };
            let cons = unsafe { ring::Consumer::attach(base) };

            let mut worker = Worker::new(store, None, Tier::Durable, "127.0.0.1", 0).expect("listen");
            let port = bound_port(worker.listen_fd);
            worker.set_ring_producers(vec![prod]);
            worker.set_sync_ack(sync_ack);
            if let Some(p) = policy {
                worker.set_durability_policy(p);
            }
            Fixture { port, _buf: buf, cons, worker, kinds: Vec::new() }
        }

        /// Run the event loop until the client thread finishes, then return
        /// every (key, is_tombstone) the rings received, in order.
        fn run(&mut self, client: impl FnOnce(u16) + Send + 'static) -> Vec<(Vec<u8>, bool)> {
            let done = Arc::new(AtomicBool::new(false));
            let flag = done.clone();
            let port = self.port;
            let h = std::thread::spawn(move || {
                client(port);
                flag.store(true, Ordering::SeqCst);
            });
            let _ = self
                .worker
                .run_with(
                    || {
                        if done.load(Ordering::SeqCst) {
                            Tick::Stop
                        } else {
                            Tick::Continue
                        }
                    },
                    5,
                );
            h.join().expect("client thread");
            let mut got = Vec::new();
            self.cons.drain(usize::MAX, |k, _v, e, kind| {
                got.push((k.to_vec(), e == DELETE_TOMBSTONE));
                self.kinds.push(kind);
            });
            got
        }

        /// Whether every record drained by the last `run` was staged by
        /// reference rather than carrying its value inline.
        fn all_by_ref(&self) -> bool {
            !self.kinds.is_empty() && self.kinds.iter().all(|k| k & ring::KIND_REF != 0)
        }
    }

    /// The port the kernel chose for a `:0` bind.
    fn bound_port(fd: RawFd) -> u16 {
        let mut addr: libc::sockaddr_in = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockname(fd, &mut addr as *mut _ as *mut libc::sockaddr, &mut len)
        };
        assert_eq!(rc, 0, "getsockname");
        u16::from_be(addr.sin_port)
    }

    fn send(port: u16, lines: &[&str]) -> Vec<String> {
        let s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
        // Two seconds, not half of one: the suite shares one process, and under its
        // load an expected reply can take longer. A held reply still reads as
        // nothing, only later.
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut w = &s;
        for l in lines {
            write!(w, "{l}\r\n").unwrap();
        }
        w.flush().unwrap();
        let mut out = Vec::new();
        let mut r = BufReader::new(&s);
        for _ in 0..lines.len() {
            let mut line = String::new();
            match r.read_line(&mut line) {
                Ok(0) | Err(_) => break, // closed, or the reply is being held
                Ok(_) => out.push(line.trim_end().to_string()),
            }
        }
        out
    }

    fn keys(got: &[(Vec<u8>, bool)]) -> Vec<String> {
        got.iter()
            .map(|(k, tomb)| {
                format!("{}{}", if *tomb { "-" } else { "+" }, String::from_utf8_lossy(k))
            })
            .collect()
    }

    /// The whole point of #164: on one instance, a durable prefix reaches the
    /// ring and an ephemeral one never does.
    #[test]
    fn only_keys_the_policy_persists_reach_the_ring() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("mixed", Some(policy), false);
        let got = fx.run(|port| {
            send(
                port,
                &[
                    "SET acme:cert v1",
                    "SET cache:page v2",
                    "SET acme:acct v3",
                    "GET cache:page",
                ],
            );
        });
        assert_eq!(keys(&got), vec!["+acme:cert", "+acme:acct"]);
    }

    /// The case the per-key filter in the drain loop exists for: one command
    /// whose keys straddle the policy. The cheap per-command gate cannot
    /// decide this one -- it says "yes, something here persists" -- so the
    /// split has to happen per staged record or the ephemeral half rides along.
    #[test]
    fn a_multi_key_write_spanning_both_tiers_stages_only_the_durable_half() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("mset", Some(policy), false);
        let got = fx.run(|port| {
            send(port, &["MSET acme:a v1 cache:b v2 acme:c v3"]);
        });
        assert_eq!(keys(&got), vec!["+acme:a", "+acme:c"]);
    }

    /// The mirror image: a mixed MSET on a mostly-durable instance.
    #[test]
    fn a_multi_key_write_drops_the_ephemeral_half_under_a_durable_default() {
        let policy = Policy::parse(Tier::Durable, "cache:=ephemeral").unwrap();
        let mut fx = Fixture::new("mset2", Some(policy), false);
        let got = fx.run(|port| {
            send(port, &["MSET routing:a v1 cache:b v2"]);
        });
        assert_eq!(keys(&got), vec!["+routing:a"]);
    }

    /// A value over `INLINE_MAX` is staged by REFERENCE: the ring record
    /// carries the entry's version and the persistence worker reads the bytes
    /// out of the shared segment. That is a second branch inside the drain
    /// loop, reached only by large values, and the per-key filter has to hold
    /// on both sides of it -- an ephemeral large value must not be staged, and
    /// a durable one must still take the reference path rather than being
    /// copied into the ring.
    ///
    /// Every other test here uses values of a dozen bytes, so without this the
    /// large-value path had no coverage under a policy at all.
    #[test]
    fn a_large_value_is_filtered_and_still_staged_by_reference() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("bigval", Some(policy), false);
        // One command straddling the policy, so the per-command gate cannot
        // decide it and the drain-loop filter is the thing under test -- and
        // both values are past INLINE_MAX (8 KiB), so the record that does get
        // staged takes the by-reference branch inside that same loop.
        let big_a = "a".repeat(INLINE_MAX * 2);
        let big_c = "c".repeat(INLINE_MAX * 2);
        let got = fx.run(move |port| {
            send(port, &[&format!("MSET acme:big {big_a} cache:big {big_c}")]);
        });
        assert_eq!(keys(&got), vec!["+acme:big"], "only the durable large value is staged");
        assert!(fx.all_by_ref(), "a value over INLINE_MAX stages by reference, kinds={:?}", fx.kinds);
    }

    /// The mirror: a large value the policy calls ephemeral must not reach the
    /// ring by either path, and must not leave a staged-sequence marker on the
    /// entry that eviction would then respect.
    #[test]
    fn a_large_ephemeral_value_is_not_staged_at_all() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("bigeph", Some(policy), false);
        let big = "z".repeat(INLINE_MAX * 2);
        let got = fx.run(move |port| {
            send(port, &[&format!("SET cache:big {big}")]);
        });
        assert!(got.is_empty(), "nothing should reach the ring, got {:?}", keys(&got));
    }

    /// A DEL is staged on the same predicate as the write, so an ephemeral key
    /// -- which never had a row -- does not spend a ring record on a tombstone
    /// the pre-flight reserved no room for.
    ///
    /// The delete has to STRADDLE the policy to test the per-key check. A
    /// single-key ephemeral DEL never reaches it: the per-command gate ahead
    /// of the dispatch already answered no, so the site at `:2035` could be
    /// deleted outright and a one-key-at-a-time version of this test would
    /// still pass. `DEL a b` is where the two answers differ -- the command
    /// stages something, and only one of its keys.
    #[test]
    fn a_delete_is_staged_on_the_same_predicate_as_the_write() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("del", Some(policy), false);
        let got = fx.run(|port| {
            send(
                port,
                &["SET acme:cert v1", "SET cache:page v2", "DEL acme:cert cache:page"],
            );
        });
        assert_eq!(keys(&got), vec!["+acme:cert", "-acme:cert"]);
    }

    /// FLUSHDB has no key to ask about, so it filters per victim instead.
    #[test]
    fn flushdb_tombstones_only_the_victims_that_were_persisted() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("flush", Some(policy), false);
        let mut got = fx.run(|port| {
            send(port, &["SET acme:cert v1", "SET cache:page v2", "FLUSHDB"]);
        });
        got.retain(|(_, tomb)| *tomb);
        assert_eq!(keys(&got), vec!["-acme:cert"]);
    }

    /// The tombstone half of sync-ack, which the two tests above cannot reach:
    /// they run with sync-ack off, so `holds_reply` short-circuits on the flag
    /// and the policy is never consulted on a DEL at all. A tombstone is the
    /// one record whose loss silently *resurrects* data, so it has to be held
    /// on exactly the terms its write was.
    ///
    /// Nothing drains the ring here, so a held reply never arrives -- the same
    /// tell `a_relaxed_write_is_staged_but_not_held` uses.
    #[test]
    fn a_tombstone_holds_the_reply_on_the_same_terms_as_the_write() {
        let policy = Policy::parse(Tier::Ephemeral, "rx:=relaxed, dx:=durable").unwrap();
        let mut fx = Fixture::new("deltomb", Some(policy), true);
        let (tx, rx) = std::sync::mpsc::channel();
        let mut got = fx.run(move |port| {
            // Each on its own connection: the durable SET holds its own reply.
            send(port, &["SET dx:k v1"]);
            send(port, &["SET rx:k v1"]);
            send(port, &["SET cache:k v1"]);
            let durable = send(port, &["DEL dx:k"]);
            let relaxed = send(port, &["DEL rx:k"]);
            let ephemeral = send(port, &["DEL cache:k"]);
            tx.send((durable, relaxed, ephemeral)).unwrap();
        });
        let (durable, relaxed, ephemeral) = rx.recv().expect("client result");
        assert!(durable.is_empty(), "a durable DEL waits for its tombstone, got {durable:?}");
        assert_eq!(relaxed, vec![":1"], "a relaxed DEL acks before its tombstone commits");
        assert_eq!(ephemeral, vec![":1"], "an ephemeral DEL stages nothing to wait for");
        got.retain(|(_, tomb)| *tomb);
        assert_eq!(keys(&got), vec!["-dx:k", "-rx:k"], "and only the staged keys are tombstoned");
    }

    /// FLUSHDB's own hold, for the same reason and by the same predicate.
    ///
    /// The three cases have to be distinguished, not just the outer two: a
    /// flush whose victims were never staged has nothing to wait for and one
    /// with a durable victim does, but a `relaxed` victim is staged *and* not
    /// waited on -- which is the only case that tells the policy apart from
    /// the sync-ack flag. Without it, dropping the policy from this site
    /// leaves every assertion here still passing.
    #[test]
    fn flushdb_holds_its_reply_only_for_a_victim_the_policy_holds() {
        let policy = Policy::parse(Tier::Ephemeral, "dx:=durable, rx:=relaxed").unwrap();
        let mut fx = Fixture::new("flushhold", Some(policy), true);
        let (tx, rx) = std::sync::mpsc::channel();
        let mut got = fx.run(move |port| {
            send(port, &["SET cache:a v1", "SET cache:b v2"]);
            let ephemeral_only = send(port, &["FLUSHDB"]);
            send(port, &["SET rx:k v1"]);
            let relaxed_only = send(port, &["FLUSHDB"]);
            send(port, &["SET dx:k v1"]);
            let with_durable = send(port, &["FLUSHDB"]);
            tx.send((ephemeral_only, relaxed_only, with_durable)).unwrap();
        });
        let (ephemeral_only, relaxed_only, with_durable) = rx.recv().expect("client result");
        assert_eq!(ephemeral_only, vec!["+OK"], "nothing was staged, so nothing is waited on");
        assert_eq!(relaxed_only, vec!["+OK"], "a relaxed victim is staged but not waited on");
        assert!(with_durable.is_empty(), "a durable victim holds the flush, got {with_durable:?}");
        got.retain(|(_, tomb)| *tomb);
        assert_eq!(keys(&got), vec!["-rx:k", "-dx:k"], "and only the staged victims are tombstoned");
    }

    /// Strings are not the only thing staged. An aggregate write (hash, list,
    /// set, zset) reaches the ring through its own `stages.push`, which
    /// re-reads the whole value out of the store and picks inline or
    /// by-reference for itself. Every other test here writes strings, so a
    /// policy had never been applied to that site at all.
    #[test]
    fn an_aggregate_write_follows_the_policy_like_a_string_does() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("aggr", Some(policy), false);
        let got = fx.run(|port| {
            send(
                port,
                &[
                    "HSET acme:h f v",
                    "HSET cache:h f v",
                    "LPUSH acme:l v",
                    "LPUSH cache:l v",
                    "SADD acme:s v",
                    "SADD cache:s v",
                    "ZADD acme:z 1 v",
                    "ZADD cache:z 1 v",
                ],
            );
        });
        assert_eq!(keys(&got), vec!["+acme:h", "+acme:l", "+acme:s", "+acme:z"]);
    }

    /// The aggregate case that reaches the DRAIN filter rather than the
    /// per-command gate. Aggregate writes are single-key, so the gate ahead of
    /// the dispatch answers each of them on its own and the per-record filter
    /// never has to disagree -- the test above passes with either gate removed,
    /// because the other one still catches it.
    ///
    /// `SMOVE src dst member` is the exception: it writes both keys, so one
    /// command straddles the policy. The gate says yes for the durable
    /// destination and the ephemeral source has to be dropped per record, the
    /// same way `MSET` is.
    #[test]
    fn a_set_move_across_the_policy_stages_only_the_covered_side() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("smove", Some(policy), false);
        let got = fx.run(|port| {
            send(port, &["SADD cache:src a b", "SMOVE cache:src acme:dst a"]);
        });
        assert_eq!(keys(&got), vec!["+acme:dst"], "the ephemeral source is not staged");
    }

    /// With no policy set, every write goes through the rings exactly as it
    /// did before per-key durability existed.
    #[test]
    fn no_policy_is_the_old_instance_wide_behaviour() {
        let mut fx = Fixture::new("legacy", None, false);
        let got = fx.run(|port| {
            send(port, &["SET acme:cert v1", "SET cache:page v2"]);
        });
        assert_eq!(keys(&got), vec!["+acme:cert", "+cache:page"]);
    }

    /// `relaxed` is the tier that makes per-key acking more than a rename: the
    /// record goes to the ring like a durable one, but the reply does not wait
    /// for it. Nothing drains the ring here, so a held reply never arrives --
    /// which is how a relaxed write is told from a durable one.
    #[test]
    fn a_relaxed_write_is_staged_but_not_held() {
        let policy = Policy::parse(Tier::Ephemeral, "rx:=relaxed, dx:=durable").unwrap();
        let mut fx = Fixture::new("relaxed", Some(policy), true);
        let (tx, rx) = std::sync::mpsc::channel();
        let got = fx.run(move |port| {
            let relaxed = send(port, &["SET rx:k v1"]);
            let durable = send(port, &["SET dx:k v1"]);
            tx.send((relaxed, durable)).unwrap();
        });
        let (relaxed, durable) = rx.recv().expect("client result");
        assert_eq!(relaxed, vec!["+OK"], "relaxed acks before its record commits");
        assert!(durable.is_empty(), "durable waits for its record, got {durable:?}");
        // Both were staged; only the wait differs.
        assert_eq!(keys(&got), vec!["+rx:k", "+dx:k"]);
    }

    /// An ephemeral key is acked immediately on an instance whose sync-ack is
    /// on for the durable prefix beside it. Nothing drains the ring here, so a
    /// held reply never arrives -- which is exactly how the two are told apart.
    #[test]
    fn an_ephemeral_write_is_not_held_behind_a_durable_ack() {
        let policy = Policy::parse(Tier::Ephemeral, "acme:=durable").unwrap();
        let mut fx = Fixture::new("ack", Some(policy), true);
        let (tx, rx) = std::sync::mpsc::channel();
        fx.run(move |port| {
            let ephemeral = send(port, &["SET cache:page v1"]);
            let durable = send(port, &["SET acme:cert v1"]);
            tx.send((ephemeral, durable)).unwrap();
        });
        let (ephemeral, durable) = rx.recv().expect("client result");
        assert_eq!(ephemeral, vec!["+OK"], "an ephemeral write promises nothing, so it acks now");
        assert!(
            durable.is_empty(),
            "a durable write must wait for its record to commit, got {durable:?}"
        );
    }

    // ---- the auth gate (0.9.2 release test: unauthenticated keyless commands) ----
    //
    // With a credential loaded, the gate used to cover only commands that take
    // keys, plus pub/sub. An unauthenticated client could still PING, DBSIZE,
    // list every key name with KEYS or SCAN, and FLUSHALL the lot.

    /// The username and secret every gate test authenticates with.
    const SVC: (&str, &str) = ("svc", "s3cret");

    /// A worker on 127.0.0.1 with `svc` as an exempt service credential, or
    /// with no credentials at all when `creds` is false.
    fn gate_worker(tag: &str, creds: bool) -> (Worker, u16) {
        let seg = format!("pgks_t_gate_{tag}_{}", std::process::id());
        let cfg = Config::for_capacity(1, 512, 64);
        let store = Arc::new(Store::create(&seg, &cfg).expect("shmem"));
        let mut worker =
            Worker::new(store, None, Tier::Ephemeral, "127.0.0.1", 0).expect("listen");
        let port = bound_port(worker.listen_fd);
        if creds {
            let mut map = HashMap::new();
            let (user, pass) = SVC;
            map.insert(
                user.to_string(),
                Cred { secret: pass.into(), role: "service_role".into(), tenant: String::new() },
            );
            worker.set_auth_config(AuthConfig {
                creds: map,
                acl: HashMap::new(),
                exempt: ["service_role".to_string()].into_iter().collect(),
            });
        }
        (worker, port)
    }

    /// Serve `worker` until `client` returns, and hand back what it returned.
    fn serve<T: Send + 'static>(
        mut worker: Worker,
        port: u16,
        client: impl FnOnce(u16) -> T + Send + 'static,
    ) -> T {
        let done = Arc::new(AtomicBool::new(false));
        let flag = done.clone();
        let h = std::thread::spawn(move || {
            let out = client(port);
            flag.store(true, Ordering::SeqCst);
            out
        });
        let _ = worker.run_with(
            || if done.load(Ordering::SeqCst) { Tick::Stop } else { Tick::Continue },
            5,
        );
        h.join().expect("client thread")
    }

    /// Every command an unauthenticated client may not run, keyless ones
    /// included. One per line so a failure names the command.
    const REFUSED_UNAUTHENTICATED: &[&str] = &[
        "PING", "ECHO hi", "DBSIZE", "KEYS *", "SCAN 0", "RANDOMKEY", "FLUSHALL", "FLUSHDB",
        "DEBUG OBJECT k", "CONFIG GET maxmemory", "INFO", "CLIENT ID", "CLIENT SETNAME x",
        "CLUSTER INFO", "CLUSTER SLOTS", "MEMORY USAGE k", "COMMAND COUNT", "SELECT 0", "TIME",
        "MULTI", "WATCH k", "UNWATCH", "SUBSCRIBE ch", "PSUBSCRIBE ch*", "PUBLISH ch m",
        "PUBSUB CHANNELS", "GET k", "SET k v",
    ];

    const NOAUTH: &str = "-NOAUTH Authentication required.";
    const WRONGPASS: &str = "-WRONGPASS invalid username-password pair or user is disabled.";

    /// Each refused command on a fresh connection, so one command's state
    /// (MULTI, a subscription) cannot change what the next one is told.
    fn replies_unauthenticated(port: u16) -> Vec<(String, Vec<String>)> {
        REFUSED_UNAUTHENTICATED
            .iter()
            .map(|c| (c.to_string(), send(port, &[c])))
            .collect()
    }

    fn assert_all_refused(got: &[(String, Vec<String>)]) {
        let leaked: Vec<_> =
            got.iter().filter(|(_, r)| r.first().map(String::as_str) != Some(NOAUTH)).collect();
        assert!(leaked.is_empty(), "ran without AUTH: {leaked:?}");
    }

    #[test]
    fn every_command_but_the_handshake_is_refused_before_auth() {
        let (worker, port) = gate_worker("keyless", true);
        let got = serve(worker, port, replies_unauthenticated);
        assert_all_refused(&got);
    }

    #[test]
    fn the_handshake_commands_still_run_before_auth() {
        let (worker, port) = gate_worker("handshake", true);
        let got = serve(worker, port, |p| (send(p, &["QUIT"]), send(p, &["RESET"])));
        assert_eq!(got.0, vec!["+OK"]);
        assert_eq!(got.1, vec!["+RESET"]);
    }

    #[test]
    fn auth_then_opens_every_command() {
        let (worker, port) = gate_worker("authed", true);
        let got = serve(worker, port, |p| {
            send(p, &["AUTH svc s3cret", "PING", "SET k v", "DBSIZE", "FLUSHALL", "DBSIZE"])
        });
        assert_eq!(got, vec!["+OK", "+PONG", "+OK", ":1", "+OK", ":0"]);
    }

    #[test]
    fn a_wrong_password_leaves_the_gate_shut() {
        let (worker, port) = gate_worker("wrongpass", true);
        let got = serve(worker, port, |p| send(p, &["AUTH svc nope", "PING"]));
        assert_eq!(got, vec![WRONGPASS, NOAUTH]);
    }

    /// Redis refuses a bare HELLO from an unauthenticated client with its own
    /// NOAUTH, and accepts `HELLO <proto> AUTH user pass` as the login.
    #[test]
    fn hello_needs_auth_and_hello_auth_logs_in() {
        let (worker, port) = gate_worker("hello", true);
        let got = serve(worker, port, |p| {
            (send(p, &["HELLO 3", "PING"]), send(p, &["HELLO 3 AUTH svc s3cret", "PING"]))
        });
        assert!(
            got.0[0].starts_with("-NOAUTH HELLO must be called with the client already authenticated"),
            "bare HELLO: {:?}",
            got.0
        );
        assert_eq!(got.0[1], NOAUTH, "a refused HELLO must not log in");
        assert_eq!(got.1[0], "%7", "HELLO 3 AUTH answers with the RESP3 handshake map");
    }

    /// Before login an unknown command is refused like any other, so an
    /// unauthenticated client cannot probe which commands exist. After login it
    /// gets the ordinary unknown-command error, not NOAUTH.
    #[test]
    fn an_unknown_command_is_noauth_before_login_and_unknown_after() {
        let (worker, port) = gate_worker("unknown", true);
        let got = serve(worker, port, |p| {
            (send(p, &["NOSUCHCMD x"]), send(p, &["AUTH svc s3cret", "NOSUCHCMD x"]))
        });
        assert_eq!(got.0, vec![NOAUTH]);
        assert_eq!(got.1[0], "+OK");
        assert!(
            got.1[1].starts_with("-ERR unknown command 'NOSUCHCMD'"),
            "after AUTH: {:?}",
            got.1
        );
    }

    /// RESET drops the login, so the gate shuts again behind it.
    #[test]
    fn reset_logs_out() {
        let (worker, port) = gate_worker("reset", true);
        let got = serve(worker, port, |p| send(p, &["AUTH svc s3cret", "RESET", "PING"]));
        assert_eq!(got, vec!["+OK", "+RESET", NOAUTH]);
    }

    /// `pg_keyspace.require_auth`: with no credential loaded the server fails
    /// closed, refusing everything and accepting no password.
    #[test]
    fn require_auth_with_no_credentials_refuses_everything() {
        let (mut worker, port) = gate_worker("required", false);
        worker.set_require_auth(true);
        let got = serve(worker, port, |p| {
            let logins = send(p, &["AUTH svc s3cret", "AUTH s3cret", "HELLO 3 AUTH svc s3cret"]);
            (replies_unauthenticated(p), logins)
        });
        assert_all_refused(&got.0);
        assert_eq!(got.1, vec![WRONGPASS, WRONGPASS, WRONGPASS]);
    }

    /// The compatibility half: off and with no credentials, nothing changes.
    #[test]
    fn no_credentials_and_require_auth_off_stays_open() {
        let (worker, port) = gate_worker("open", false);
        let got = serve(worker, port, |p| send(p, &["PING", "AUTH anything", "DBSIZE"]));
        assert_eq!(got, vec!["+PONG", "+OK", ":0"]);
    }

    /// A reload can turn the requirement on under live connections.
    #[test]
    fn a_reload_applies_require_auth() {
        let (mut worker, port) = gate_worker("reload", false);
        // Each step waits on the one before it rather than on a clock: the
        // reload happens after the first PING is answered, and the second
        // PING is sent after the reload is applied.
        let [done, pinged, reloaded] = [(); 3].map(|_| Arc::new(AtomicBool::new(false)));
        let (d, p, r) = (done.clone(), pinged.clone(), reloaded.clone());
        let h = std::thread::spawn(move || {
            let before = send(port, &["PING"]);
            p.store(true, Ordering::SeqCst);
            while !r.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            let after = send(port, &["PING"]);
            d.store(true, Ordering::SeqCst);
            (before, after)
        });
        let _ = worker.run_with(
            || {
                if done.load(Ordering::SeqCst) {
                    return Tick::Stop;
                }
                if pinged.load(Ordering::SeqCst) && !reloaded.load(Ordering::SeqCst) {
                    // Applied by run_with before its next poll, so before the
                    // client can see the flag and send again.
                    reloaded.store(true, Ordering::SeqCst);
                    return Tick::Reload(Reload { require_auth: Some(true), ..Reload::default() });
                }
                Tick::Continue
            },
            5,
        );
        let (before, after) = h.join().expect("client thread");
        assert_eq!(before, vec!["+PONG"]);
        assert_eq!(after, vec![NOAUTH]);
    }

    // ---- listen address ----

    /// Only IPv4 dotted quads are bindable. Anything else used to parse as
    /// 0.0.0.0, so a typo or an IPv6 address silently listened everywhere.
    #[test]
    fn an_address_that_is_not_ipv4_is_refused_rather_than_read_as_any() {
        for (i, bad) in ["::1", "localhost", "127.0.0", "127.0.0.1.5", "", "256.0.0.1"]
            .iter()
            .enumerate()
        {
            let seg = format!("pgks_t_addr_{i}_{}", std::process::id());
            let cfg = Config::for_capacity(1, 512, 64);
            let store = Arc::new(Store::create(&seg, &cfg).expect("shmem"));
            assert!(
                Worker::new(store, None, Tier::Ephemeral, bad, 0).is_err(),
                "'{bad}' must not bind"
            );
        }
    }

    /// A specific address binds only that address: 127.0.0.2 is another
    /// loopback address on Linux, and nothing answers there.
    #[test]
    fn a_specific_address_is_the_only_one_served() {
        let (worker, port) = gate_worker("bind", false);
        let got = serve(worker, port, move |p| {
            let other = TcpStream::connect(("127.0.0.2", p)).is_ok();
            (send(p, &["PING"]), other)
        });
        assert_eq!(got.0, vec!["+PONG"]);
        assert!(!got.1, "127.0.0.2 answered on a worker bound to 127.0.0.1");
    }

    // ---- CLIENT ID and CLIENT KILL (0.9.2 release test) ----
    //
    // CLIENT ID was the socket's fd, so a connection opened after another
    // closed was handed the same id, and CLIENT KILL fell through to the
    // catch-all that answers OK, closing nothing.

    /// One open connection, for tests that need several at once. One socket,
    /// written through the reader: a cloned handle would be a second fd, and
    /// the CLIENT ID test depends on which fd numbers the server is handed.
    struct Client {
        r: BufReader<TcpStream>,
    }

    impl Client {
        fn open(port: u16) -> Client {
            let s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
            s.set_read_timeout(Some(REPLY_WAIT)).unwrap();
            Client { r: BufReader::new(s) }
        }

        /// Send one inline command and read the first line of its reply.
        fn ask(&mut self, line: &str) -> String {
            let s = self.r.get_mut();
            write!(s, "{line}\r\n").unwrap();
            s.flush().unwrap();
            let mut out = String::new();
            match self.r.read_line(&mut out) {
                Ok(0) | Err(_) => String::new(),
                Ok(_) => out.trim_end().to_string(),
            }
        }

        /// Whether the server has closed this connection: a read sees EOF.
        fn closed(&mut self) -> bool {
            let mut out = String::new();
            matches!(self.r.read_line(&mut out), Ok(0))
        }

        fn id(&mut self) -> String {
            self.ask("CLIENT ID")
        }
    }

    /// Unique per connection, also when a closed connection's fd is reused.
    #[test]
    fn client_id_is_never_handed_out_twice() {
        let (worker, port) = gate_worker("clientid", false);
        let ids = serve(worker, port, |p| {
            let mut first = Client::open(p);
            let mut ids = vec![first.id()];
            drop(first);
            std::thread::sleep(Duration::from_millis(100));
            // Several held open at once, so one of them is accepted on the
            // server-side fd the first gave back, whatever the test's own
            // client sockets take.
            let mut later: Vec<Client> = (0..6).map(|_| Client::open(p)).collect();
            ids.extend(later.iter_mut().map(Client::id));
            ids
        });
        assert!(ids.iter().all(|i| i.starts_with(':')), "{ids:?}");
        let unique: HashSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len(), "CLIENT ID repeated: {ids:?}");
    }

    /// The ids CLIENT ID hands out are the ids REDIRECT accepts.
    #[test]
    fn tracking_redirect_takes_a_client_id() {
        let (worker, port) = gate_worker("redirect", false);
        let got = serve(worker, port, |p| {
            let mut sink = Client::open(p);
            let id = sink.id();
            let mut reader = Client::open(p);
            reader.ask(&format!("CLIENT TRACKING ON REDIRECT {}", &id[1..]))
        });
        assert_eq!(got, "+OK");
    }

    #[test]
    fn client_kill_id_closes_that_connection_and_counts_it() {
        let (worker, port) = gate_worker("killid", false);
        let got = serve(worker, port, |p| {
            let mut victim = Client::open(p);
            let id = victim.id();
            let mut killer = Client::open(p);
            let reply = killer.ask(&format!("CLIENT KILL ID {}", &id[1..]));
            std::thread::sleep(Duration::from_millis(100));
            (reply, victim.closed(), killer.ask("PING"))
        });
        assert_eq!(got.0, ":1");
        assert!(got.1, "the killed connection is still open");
        assert_eq!(got.2, "+PONG", "the caller survives");
    }

    /// SKIPME defaults to yes: the caller is not killed with the rest.
    #[test]
    fn client_kill_user_skips_the_caller_by_default() {
        let (worker, port) = gate_worker("killuser", true);
        let got = serve(worker, port, |p| {
            let mut others: Vec<Client> = (0..2).map(|_| Client::open(p)).collect();
            for c in others.iter_mut() {
                c.ask("AUTH svc s3cret");
            }
            let mut killer = Client::open(p);
            killer.ask("AUTH svc s3cret");
            let reply = killer.ask("CLIENT KILL USER svc");
            std::thread::sleep(Duration::from_millis(100));
            let closed: Vec<bool> = others.iter_mut().map(Client::closed).collect();
            (reply, closed, killer.ask("PING"))
        });
        assert_eq!(got.0, ":2");
        assert_eq!(got.1, vec![true, true]);
        assert_eq!(got.2, "+PONG");
    }

    /// `SKIPME no` includes the caller, which gets its count and is then closed.
    #[test]
    fn client_kill_skipme_no_includes_the_caller() {
        let (worker, port) = gate_worker("killme", true);
        let got = serve(worker, port, |p| {
            let mut other = Client::open(p);
            other.ask("AUTH svc s3cret");
            let mut killer = Client::open(p);
            killer.ask("AUTH svc s3cret");
            let reply = killer.ask("CLIENT KILL USER svc SKIPME no");
            std::thread::sleep(Duration::from_millis(100));
            (reply, other.closed(), killer.closed())
        });
        assert_eq!(got, (":2".to_string(), true, true));
    }

    /// Only connections logged in as that user: an unauthenticated one is
    /// `default`, and a user with no credential is refused as Redis refuses it.
    #[test]
    fn client_kill_user_matches_only_that_user() {
        let (worker, port) = gate_worker("killnobody", true);
        let got = serve(worker, port, |p| {
            let mut anon = Client::open(p);
            let mut killer = Client::open(p);
            killer.ask("AUTH svc s3cret");
            let svc = killer.ask("CLIENT KILL USER svc");
            let nosuch = killer.ask("CLIENT KILL USER nosuch");
            (svc, nosuch, anon.ask("QUIT"))
        });
        assert_eq!(got.0, ":0");
        assert_eq!(got.1, "-ERR No such user 'nosuch'");
        assert_eq!(got.2, "+OK", "the unauthenticated connection was not killed");
    }

    /// The forms not implemented are refused, never answered with a false OK.
    #[test]
    fn client_kill_forms_it_cannot_do_are_errors_not_ok() {
        let (worker, port) = gate_worker("killother", false);
        let got = serve(worker, port, |p| {
            let mut c = Client::open(p);
            ["CLIENT KILL 127.0.0.1:1", "CLIENT KILL ADDR 127.0.0.1:1", "CLIENT KILL TYPE normal",
             "CLIENT KILL ID", "CLIENT KILL ID 0", "CLIENT KILL SKIPME maybe"]
                .iter()
                .map(|l| (l.to_string(), c.ask(l)))
                .collect::<Vec<_>>()
        });
        let ok: Vec<_> = got.iter().filter(|(_, r)| !r.starts_with("-ERR")).collect();
        assert!(ok.is_empty(), "not refused: {ok:?}");
    }

    // ---- commands that used to fall through to a catch-all OK ----
    //
    // CLIENT LIST, CLIENT INFO and every other CLIENT subcommand without its
    // own arm, CONFIG, SELECT and DEBUG's other subcommands all answered +OK
    // whatever they were asked, so a caller was told something had happened
    // that had not, or got OK where it expected data.

    /// The first reply line to `line` on a fresh connection.
    fn first(port: u16, line: &str) -> String {
        send(port, &[line]).into_iter().next().unwrap_or_default()
    }

    impl Client {
        /// Send one command whose reply is a bulk string, and read all of it.
        fn ask_bulk(&mut self, line: &str) -> String {
            let header = self.ask(line);
            let Some(len) = header.strip_prefix('$').and_then(|n| n.parse::<usize>().ok()) else {
                return header;
            };
            let mut body = vec![0u8; len + 2];
            std::io::Read::read_exact(&mut self.r, &mut body).expect("bulk body");
            String::from_utf8_lossy(&body[..len]).into_owned()
        }

        /// The next line the server sends unprompted, waiting up to `ms`. Empty
        /// when nothing came. Expected replies get the long default timeout (the
        /// whole suite shares one process, and under that load a reply can be
        /// slow); a check that nothing arrives waits briefly instead.
        fn read_within(&mut self, ms: u64) -> String {
            let _ = self.r.get_ref().set_read_timeout(Some(Duration::from_millis(ms)));
            let mut out = String::new();
            let _ = self.r.read_line(&mut out);
            let _ = self.r.get_ref().set_read_timeout(Some(REPLY_WAIT));
            out.trim_end().to_string()
        }

        /// What arrives unprompted in half a second, for checks that nothing does.
        fn pending(&mut self) -> String {
            self.read_within(500)
        }
    }

    /// How long a test waits for a reply it expects.
    const REPLY_WAIT: Duration = Duration::from_secs(5);

    #[test]
    fn client_list_and_info_describe_the_real_connections() {
        let (worker, port) = gate_worker("clientlist", false);
        let got = serve(worker, port, |p| {
            let mut a = Client::open(p);
            a.ask("CLIENT SETNAME alpha");
            a.ask("SUBSCRIBE ch");
            let mut b = Client::open(p);
            b.ask("CLIENT SETINFO LIB-NAME mylib");
            let id = b.id();
            (b.ask_bulk("CLIENT INFO"), b.ask_bulk("CLIENT LIST"), id)
        });
        let (info, list, id) = got;
        for field in [
            format!("id={} ", &id[1..]),
            "addr=127.0.0.1:".into(),
            "laddr=127.0.0.1:".into(),
            " fd=".into(),
            " name= ".into(),
            " db=0 ".into(),
            " sub=0 ".into(),
            " user=default ".into(),
            " redir=-1 ".into(),
            " resp=2".into(),
            "lib-name=mylib".into(),
        ] {
            assert!(info.contains(&field), "CLIENT INFO lacks `{field}`: {info:?}");
        }
        let lines: Vec<&str> = list.lines().collect();
        assert_eq!(lines.len(), 2, "CLIENT LIST: {list:?}");
        assert!(
            lines.iter().any(|l| l.contains(" name=alpha ") && l.contains(" sub=1 ")),
            "the subscriber is not listed with its name and subscription: {list:?}"
        );
    }

    /// Each CLIENT subcommand says what it did, or that it cannot.
    #[test]
    fn client_subcommands_answer_for_themselves() {
        let (worker, port) = gate_worker("clientsubs", false);
        let got = serve(worker, port, |p| {
            [
                "CLIENT GETREDIR", "CLIENT NO-EVICT on", "CLIENT NO-EVICT maybe",
                "CLIENT NO-TOUCH on", "CLIENT NO-TOUCH off", "CLIENT UNPAUSE",
                "CLIENT PAUSE 10", "CLIENT REPLY off", "CLIENT REPLY on",
                "CLIENT TRACKINGINFO", "CLIENT UNBLOCK 1", "CLIENT SETINFO LIB-VER 1.0",
                "CLIENT SETINFO bogus x", "CLIENT nosuch",
            ]
            .iter()
            .map(|l| first(p, l))
            .collect::<Vec<_>>()
        });
        let want = [
            ":-1", "+OK", "-ERR syntax error",
            "-ERR CLIENT NO-TOUCH ON is not supported", "+OK", "+OK",
            "-ERR CLIENT PAUSE is not supported", "-ERR CLIENT REPLY OFF is not supported", "+OK",
            "-ERR CLIENT TRACKINGINFO is not supported", ":0", "+OK",
            "-ERR Unrecognized option 'bogus'", "-ERR unknown subcommand 'nosuch'. Try CLIENT HELP.",
        ];
        for (g, w) in got.iter().zip(want) {
            assert!(g.starts_with(w), "got {g:?}, want it to start {w:?}; all: {got:?}");
        }
    }

    #[test]
    fn select_config_and_debug_are_not_a_blanket_ok() {
        let (worker, port) = gate_worker("cfgsel", false);
        let got = serve(worker, port, |p| {
            [
                "SELECT 0", "SELECT 1", "SELECT x", "CONFIG GET databases", "CONFIG GET maxmemory",
                "CONFIG SET maxmemory 1", "CONFIG RESETSTAT", "CONFIG REWRITE", "CONFIG nosuch",
                "DEBUG SLEEP 0", "DEBUG SLEEP 1", "DEBUG RELOAD",
            ]
            .iter()
            .map(|l| first(p, l))
            .collect::<Vec<_>>()
        });
        let want = [
            "+OK", "-ERR DB index is out of range", "-ERR value is not an integer or out of range",
            "*2", "*0", "-ERR CONFIG SET is not supported", "-ERR CONFIG RESETSTAT is not supported",
            "-ERR CONFIG REWRITE is not supported", "-ERR unknown subcommand 'nosuch'. Try CONFIG HELP.",
            "+OK", "-ERR DEBUG SLEEP is not supported", "-ERR DEBUG RELOAD is not supported",
        ];
        for (g, w) in got.iter().zip(want) {
            assert!(g.starts_with(w), "got {g:?}, want it to start {w:?}; all: {got:?}");
        }
    }

    /// A REDIRECT target that closes is gone for good: a connection that is
    /// later accepted on the same fd must never receive the invalidations.
    #[test]
    fn a_redirect_never_reaches_a_connection_that_reused_the_fd() {
        let (worker, port) = gate_worker("redirfd", false);
        let got = serve(worker, port, |p| {
            let mut writer = Client::open(p);
            writer.ask("SET k v0");
            let mut reader = Client::open(p);
            // The tests share one process, so another test's socket can take the
            // freed fd first. Repeat until a connection here is accepted on it,
            // which is the case under test.
            for _ in 0..20 {
                if let Some(seen) = redirect_after_target_closes(p, &mut writer, &mut reader) {
                    return Some(seen);
                }
            }
            None
        });
        let (control, later) = got.expect("no new connection was ever accepted on a closed sink's fd");
        assert_eq!(control, "*3", "the redirect target did not get the control invalidation");
        assert!(later.iter().all(String::is_empty), "an invalidation reached a new connection: {later:?}");
    }

    /// One try of the scenario: `reader` redirects to a sink, the sink closes,
    /// new connections are opened until one sits on the sink's old fd, then
    /// `writer` invalidates. Returns the sink's control invalidation and what
    /// each new connection received, or None when the fd went elsewhere.
    fn redirect_after_target_closes(
        p: u16,
        writer: &mut Client,
        reader: &mut Client,
    ) -> Option<(String, Vec<String>)> {
        let mut sink = Client::open(p);
        let id = sink.id();
        let sink_fd = info_fd(&sink.ask_bulk("CLIENT INFO"));
        reader.ask("CLIENT TRACKING OFF");
        reader.ask(&format!("CLIENT TRACKING ON REDIRECT {}", &id[1..]));
        reader.ask_bulk("GET k"); // the whole reply, or later asks read its value
        // Control: while the sink is open, the redirect does reach it.
        // A value no earlier try wrote, so the write changes the key.
        writer.ask(&format!("SET k control{}", &id[1..]));
        let control = sink.read_within(5000);
        reader.ask_bulk("GET k"); // tracked again, for the write below
        drop(sink);
        // Until the server has closed the sink, its fd is not free to reuse.
        let gone = format!("id={} ", &id[1..]);
        for _ in 0..50 {
            if !writer.ask_bulk("CLIENT LIST").contains(&gone) {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let mut later: Vec<Client> = Vec::new();
        let mut reused = false;
        while !reused && later.len() < 8 {
            let mut c = Client::open(p);
            reused = info_fd(&c.ask_bulk("CLIENT INFO")) == sink_fd;
            later.push(c);
        }
        if !reused {
            return None;
        }
        writer.ask("SET k v1");
        std::thread::sleep(Duration::from_millis(100));
        Some((control, later.iter_mut().map(Client::pending).collect()))
    }

    /// The `fd=` field of a CLIENT INFO line.
    fn info_fd(info: &str) -> String {
        info.split(' ').find(|f| f.starts_with("fd=")).unwrap_or_default().to_string()
    }

    // ---- A client that half-closes (0.9.2 release test round 2, R2-FF1) ----
    //
    // A client that sent its commands and then shut down its sending side
    // stayed open on the server for good, in CLOSE_WAIT and in CLIENT LIST,
    // until CLIENT KILL or a restart. The commands and the end of stream
    // arrived in one read, the read loop stopped at the short read, and the
    // poller, edge-triggered, never reported the socket readable again. Anyone
    // who could reach the port could pile up sockets, with a password or not.

    /// Writes `lines`, shuts down the sending side, and reads until the server
    /// closes or REPLY_WAIT passes: every reply line, and whether it closed.
    fn half_close(port: u16, lines: &[&str]) -> (Vec<String>, bool) {
        let s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
        s.set_read_timeout(Some(REPLY_WAIT)).unwrap();
        let mut w = &s;
        for l in lines {
            write!(w, "{l}\r\n").unwrap();
        }
        w.flush().unwrap();
        s.shutdown(std::net::Shutdown::Write).unwrap();
        let mut r = BufReader::new(&s);
        let mut out = Vec::new();
        loop {
            let mut line = String::new();
            match r.read_line(&mut line) {
                Ok(0) => return (out, true),
                Ok(_) => out.push(line.trim_end().to_string()),
                Err(_) => return (out, false),
            }
        }
    }

    #[test]
    fn a_half_closed_connection_is_answered_then_closed() {
        let (worker, port) = gate_worker("halfclose", false);
        let got = serve(worker, port, |p| half_close(p, &["PING", "PING"]));
        assert_eq!(got, (vec!["+PONG".to_string(), "+PONG".to_string()], true));
    }

    #[test]
    fn a_half_closed_connection_that_never_logged_in_is_closed() {
        let (worker, port) = gate_worker("halfnoauth", true);
        let got = serve(worker, port, |p| half_close(p, &["PING"]));
        assert_eq!(got, (vec![NOAUTH.to_string()], true));
    }

    #[test]
    fn a_half_closed_connection_with_a_command_cut_short_is_closed() {
        let (worker, port) = gate_worker("halfcut", false);
        let got = serve(worker, port, |p| half_close(p, &["*2", "$3", "GET"]));
        assert_eq!(got, (Vec::new(), true));
    }

    // ---- how much a client can make the server buffer ----

    /// Sends `req` and then `more` over and over until the server closes the
    /// connection, stops taking bytes, or `cap` bytes went out. Returns how many
    /// were taken, and whether the connection was closed.
    fn pour(s: &TcpStream, req: &[u8], more: &[u8], cap: usize) -> (usize, bool) {
        s.set_write_timeout(Some(Duration::from_millis(500))).unwrap();
        let mut w = s;
        let mut sent = 0;
        let mut part = req;
        loop {
            while !part.is_empty() {
                match w.write(part) {
                    Ok(n) => {
                        sent += n;
                        part = &part[n..];
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return (sent, false),
                    Err(_) => return (sent, true),
                }
            }
            if sent >= cap {
                return (sent, false);
            }
            part = more;
        }
    }

    #[test]
    fn a_line_that_never_ends_closes_the_connection() {
        for (tag, creds) in [("endless", false), ("endlessauth", true)] {
            let (worker, port) = gate_worker(tag, creds);
            let (sent, closed) = serve(worker, port, |p| {
                let s = TcpStream::connect(("127.0.0.1", p)).expect("connect");
                pour(&s, b"", &[b'A'; 4096], 64 << 20)
            });
            assert!(closed, "{tag}: still open after {sent} bytes with no newline");
        }
    }

    #[test]
    fn before_auth_a_large_command_closes_the_connection() {
        let bulk = format!("*2\r\n$3\r\nGET\r\n${}\r\n", resp::UNAUTH_MAX_BULK_LEN + 1);
        let args = format!("*{}\r\n$4\r\nMGET\r\n", resp::UNAUTH_MAX_ARGS + 1);
        for (tag, header) in [("bulk", bulk), ("args", args)] {
            // Refused on the header alone, where a login is required.
            let (worker, port) = gate_worker(tag, true);
            let h = header.clone();
            let closed = serve(worker, port, move |p| {
                let mut c = Client::open(p);
                c.r.get_mut().write_all(h.as_bytes()).unwrap();
                c.closed()
            });
            assert!(closed, "{tag}: accepted before AUTH");

            // Where none is, the same header is an ordinary command.
            let (worker, port) = gate_worker(&format!("{tag}open"), false);
            let closed = serve(worker, port, move |p| {
                let mut c = Client::open(p);
                c.r.get_mut().set_read_timeout(Some(Duration::from_millis(300))).unwrap();
                c.r.get_mut().write_all(header.as_bytes()).unwrap();
                c.closed()
            });
            assert!(!closed, "{tag}: refused with no login required");
        }
    }

    /// The tighter limits end at the AUTH, not at the end of the packet it came
    /// in, and a value several times READ_BUDGET arrives whole.
    #[test]
    fn after_auth_a_large_value_is_accepted() {
        let (worker, port) = gate_worker("authbig", true);
        let (replies, ok) = serve(worker, port, |p| {
            let mut c = Client::open(p);
            let val: Vec<u8> = (0..5 * READ_BUDGET).map(|i| b'a' + (i % 23) as u8).collect();
            let mut req = format!(
                "AUTH {} {}\r\n*2\r\n$4\r\nECHO\r\n${}\r\n",
                SVC.0,
                SVC.1,
                val.len()
            )
            .into_bytes();
            req.extend_from_slice(&val);
            req.extend_from_slice(b"\r\n");
            c.r.get_mut().write_all(&req).unwrap();
            let mut lines = Vec::new();
            for _ in 0..2 {
                let mut l = String::new();
                c.r.read_line(&mut l).unwrap();
                lines.push(l.trim_end().to_string());
            }
            let mut got = vec![0; val.len()];
            let read = c.r.read_exact(&mut got).is_ok();
            (lines, read && got == val)
        });
        assert_eq!(replies, ["+OK", &format!("${}", 5 * READ_BUDGET)]);
        assert!(ok, "the value came back changed");
    }

    /// A worker with two tenant credentials and one exempt service credential.
    fn tenant_worker(tag: &str) -> (Worker, u16) {
        let seg = format!("pgks_t_tenant_{tag}_{}", std::process::id());
        let cfg = Config::for_capacity(1, 512, 64);
        let store = Arc::new(Store::create(&seg, &cfg).expect("shmem"));
        let mut worker =
            Worker::new(store, None, Tier::Ephemeral, "127.0.0.1", 0).expect("listen");
        let port = bound_port(worker.listen_fd);
        let mut creds = HashMap::new();
        for (user, secret, role, tenant) in [
            ("alice", "alice-pw", "role_a", "tenant_a"),
            ("bob", "bob-pw", "role_b", "tenant_b"),
            ("svc", "s3cret", "service_role", ""),
        ] {
            creds.insert(
                user.to_string(),
                Cred { secret: secret.into(), role: role.into(), tenant: tenant.into() },
            );
        }
        let allow = || vec![AclRule { prefix: Vec::new(), can_read: true, can_write: true }];
        let mut acl = HashMap::new();
        acl.insert("role_a".to_string(), allow());
        acl.insert("role_b".to_string(), allow());
        worker.set_auth_config(AuthConfig {
            creds,
            acl,
            exempt: ["service_role".to_string()].into_iter().collect(),
        });
        (worker, port)
    }

    #[test]
    fn memory_and_debug_scope_their_key_to_the_caller_tenant() {
        let (worker, port) = tenant_worker("memdebug");
        let got = serve(worker, port, |p| {
            let mut a = Client::open(p);
            assert_eq!(a.ask("AUTH alice alice-pw"), "+OK");
            let mut b = Client::open(p);
            assert_eq!(b.ask("AUTH bob bob-pw"), "+OK");
            assert_eq!(b.ask("SET secret val"), "+OK");
            assert_eq!(a.ask("SET own val"), "+OK");
            (
                a.ask("MEMORY USAGE secret"),
                a.ask("DEBUG OBJECT secret"),
                a.ask("MEMORY USAGE own"),
                a.ask("DEBUG OBJECT own"),
            )
        });
        assert_eq!(got.0, "$-1", "another tenant's key was measured");
        assert_eq!(got.1, "-ERR no such key", "another tenant's key was described");
        assert!(got.2.starts_with(':') && got.2 != ":0", "own key size: {}", got.2);
        assert!(got.3.starts_with("+Value at"), "own key object: {}", got.3);
    }

    #[test]
    fn client_list_kill_redirect_and_dbsize_stay_in_the_caller_tenant() {
        let (worker, port) = tenant_worker("tenantclient");
        let got = serve(worker, port, |p| {
            let mut a = Client::open(p);
            assert_eq!(a.ask("AUTH alice alice-pw"), "+OK");
            let mut a2 = Client::open(p);
            assert_eq!(a2.ask("AUTH alice alice-pw"), "+OK");
            let mut b = Client::open(p);
            assert_eq!(b.ask("AUTH bob bob-pw"), "+OK");
            assert_eq!(b.ask("SET secret val"), "+OK");
            assert_eq!(a.ask("SET own one"), "+OK");
            let bid = b.id();
            let aid2 = a2.id();
            let redir_b = a.ask(&format!("CLIENT TRACKING ON REDIRECT {}", &bid[1..]));
            let kill_b = a.ask(&format!("CLIENT KILL ID {}", &bid[1..]));
            let alive_b = if b.closed() { "closed".to_string() } else { b.ask("PING") };
            let redir_a = a.ask(&format!("CLIENT TRACKING ON REDIRECT {}", &aid2[1..]));
            let list = a.ask_bulk("CLIENT LIST");
            let db = a.ask("DBSIZE");
            let mut svc = Client::open(p);
            assert_eq!(svc.ask("AUTH svc s3cret"), "+OK");
            let all = svc.ask_bulk("CLIENT LIST");
            let all_db = svc.ask("DBSIZE");
            (redir_b, kill_b, alive_b, redir_a, list, db, all, all_db)
        });
        assert_eq!(
            got.0, "-ERR The client ID you want redirect to does not exist",
            "redirect to another tenant's client was accepted"
        );
        assert_eq!(got.1, ":0", "another tenant's client was killed");
        assert_eq!(got.2, "+PONG", "another tenant's client did not survive");
        assert_eq!(got.3, "+OK", "redirect within the tenant was refused");
        assert!(got.4.contains("user=alice"), "alice missing from own list: {}", got.4);
        assert!(!got.4.contains("user=bob"), "bob shown to alice: {}", got.4);
        assert_eq!(got.5, ":1", "DBSIZE counted another tenant's key");
        assert!(got.6.contains("user=alice") && got.6.contains("user=bob"), "exempt list: {}", got.6);
        assert_eq!(got.7, ":2", "exempt DBSIZE should count every key");
    }

    /// Complete commands, so the parser never objects. What has to stop is the
    /// reading, or everything the client sends piles up behind the commands
    /// waiting to run. Once the client reads, every command is still answered.
    #[test]
    fn a_client_that_does_not_read_is_not_read_from() {
        const CAP: usize = 64 << 20;
        for (tag, creds) in [("noread", false), ("noreadauth", true)] {
            let (worker, port) = gate_worker(tag, creds);
            let (sent, answered) = serve(worker, port, |p| {
                let s = TcpStream::connect(("127.0.0.1", p)).expect("connect");
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let (sent, _) = pour(&s, b"", &b"PING\r\n".repeat(1000), CAP);
                if sent >= CAP {
                    return (sent, 0);
                }
                s.shutdown(std::net::Shutdown::Write).unwrap();
                let answered = BufReader::new(&s).lines().map_while(Result::ok).count();
                (sent, answered)
            });
            assert!(sent < CAP, "{tag}: the server took all {sent} bytes");
            assert_eq!(answered, sent / 6, "{tag}: commands left unanswered");
        }
    }
}
