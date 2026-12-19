//! The table-change feed: which tables did the last drain pass see written.
//!
//! The invalidation worker already reads every committed change from WAL to keep
//! the Mode B row cache coherent. After each pass it also publishes one message
//! naming the distinct tables that changed, so a subscriber (the REST response
//! cache in supatype-server) can keep a per-table write count and let a write
//! make older saved answers stop matching. This module is the part of that which
//! needs no Postgres: the message, its channel, the epoch/seq bookkeeping and
//! the rule for when the worker must say "everything".
//!
//! Message (JSON, UTF-8), one per drain pass per database, heartbeats included:
//!
//! ```json
//! {"v":1,"db":"postgres","epoch":"9f2c4a1b7e3d5c60","seq":42,"interval_ms":200,"all":false,"tables":["public.company"]}
//! ```
//!
//! The guarantee the worker keeps: every committed write to any table in the
//! database appears in `tables` of some message, or in a message with `all` set,
//! or the feed stops. A subscriber treats a silent feed as down.

use std::collections::{BTreeSet, HashSet};

/// The channel name a subscriber uses. The worker publishes to
/// `{tenant}:supacache:table_changes` when `pg_keyspace.tenant` is set, which is
/// where a tenant-scoped RESP login subscribing to this name lands.
pub const CHANNEL: &str = "supacache:table_changes";

/// Past this many distinct tables in one pass the worker stops listing them and
/// sets `all`. A subscriber has to treat that as "everything changed" anyway.
pub const MAX_TABLES: usize = 256;

/// Message format version.
pub const VERSION: u32 = 1;

/// The channel to publish on for `tenant` (the value of `pg_keyspace.tenant`).
///
/// `None` for a tenant containing `:`, which is the scope separator: the name it
/// would produce is ambiguous, and `supacache.publish()` refuses the same value.
pub fn channel_for(tenant: &str) -> Option<String> {
    if tenant.is_empty() {
        return Some(CHANNEL.to_string());
    }
    if tenant.contains(':') {
        return None;
    }
    Some(format!("{tenant}:{CHANNEL}"))
}

/// What a pass can say about the tables it saw written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Tables {
    /// Every changed table, as `format('%I.%I', nspname, relname)`, sorted.
    Named(Vec<String>),
    /// The worker cannot name every changed table. Subscribers treat this as
    /// "everything changed".
    All,
}

/// Turn the relids a pass changed, and the names the catalogue gave them, into
/// what the message says.
///
/// `found` is every `(relid, name)` the catalogue returned: the changed
/// relations themselves, and any partitioned ancestors, because a query against
/// a partitioned table is a query that depends on its leaves. An empty `changed`
/// is a heartbeat. A relid that does not resolve (dropped since it was written)
/// or more than [`MAX_TABLES`] distinct relids is `All`, never a quiet omission.
pub fn resolve(changed: &BTreeSet<u32>, found: &[(u32, String)]) -> Tables {
    if changed.len() > MAX_TABLES {
        return Tables::All;
    }
    let known: HashSet<u32> = found.iter().map(|(id, _)| *id).collect();
    if changed.iter().any(|id| !known.contains(id)) {
        return Tables::All;
    }
    let names: BTreeSet<&String> = found.iter().map(|(_, n)| n).collect();
    Tables::Named(names.into_iter().cloned().collect())
}

/// A database's feed: the identity of one worker's ownership of its slot, and
/// the sequence of messages published under it.
#[derive(Debug, Clone)]
pub struct Feed {
    db: String,
    epoch: String,
    seq: u64,
    interval_ms: u64,
}

impl Feed {
    /// A feed starting at `seq` 0 (the first message is 1) under `epoch`.
    pub fn new(db: &str, interval_ms: u64, epoch: String) -> Self {
        Feed {
            db: db.to_string(),
            epoch,
            seq: 0,
            interval_ms,
        }
    }

    /// Continue the sequence a previous worker left off: the next message carries
    /// `seq + 1` under `epoch`.
    ///
    /// A hand-over of a database between pool workers loses nothing, because the
    /// slot keeps the changes and the next worker resumes from it. The position
    /// therefore lives with the database, not the worker, and every worker that
    /// serves it picks it up here. A new epoch is for when changes may really have
    /// been missed (a lost or recreated slot, new shared memory), and a subscriber
    /// that sees one has to discard what it knows.
    pub fn resume(&mut self, epoch: String, seq: u64) {
        self.epoch = epoch;
        self.seq = seq;
    }

    /// The `seq` of the last message built.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// The next message, for a pass that saw `tables`. Advances `seq`.
    pub fn next_message(&mut self, tables: &Tables) -> String {
        self.seq += 1;
        let (all, names): (bool, &[String]) = match tables {
            Tables::All => (true, &[]),
            Tables::Named(n) => (false, n.as_slice()),
        };
        let mut out = format!(
            "{{\"v\":{VERSION},\"db\":{},\"epoch\":{},\"seq\":{},\"interval_ms\":{},\"all\":{all},\"tables\":[",
            json_str(&self.db),
            json_str(&self.epoch),
            self.seq,
            self.interval_ms
        );
        for (i, n) in names.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&json_str(n));
        }
        out.push_str("]}");
        out
    }
}

/// An epoch is 16 lowercase hex characters.
pub fn epoch_text(bytes: [u8; 8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A JSON string literal. Table names are `%I`-quoted and may hold quotes,
/// backslashes or control characters, so they are escaped rather than trusted.
fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(ids: &[u32]) -> BTreeSet<u32> {
        ids.iter().copied().collect()
    }

    #[test]
    fn message_matches_the_contract_example() {
        let mut f = Feed::new("postgres", 1000, "9f2c4a1b7e3d5c60".to_string());
        for _ in 0..41 {
            f.next_message(&Tables::Named(vec![]));
        }
        let m = f.next_message(&Tables::Named(vec![
            "public.company".to_string(),
            "public.job_post".to_string(),
        ]));
        assert_eq!(
            m,
            "{\"v\":1,\"db\":\"postgres\",\"epoch\":\"9f2c4a1b7e3d5c60\",\"seq\":42,\
             \"interval_ms\":1000,\"all\":false,\
             \"tables\":[\"public.company\",\"public.job_post\"]}"
        );
    }

    #[test]
    fn a_heartbeat_names_nothing_and_still_counts() {
        let mut f = Feed::new("d", 200, "0000000000000000".to_string());
        assert!(f.next_message(&Tables::Named(vec![])).contains("\"seq\":1,"));
        let m = f.next_message(&Tables::Named(vec![]));
        assert!(m.contains("\"seq\":2,"));
        assert!(m.ends_with("\"all\":false,\"tables\":[]}"));
    }

    #[test]
    fn all_is_flagged_with_an_empty_list() {
        let mut f = Feed::new("d", 200, "0000000000000000".to_string());
        let m = f.next_message(&Tables::All);
        assert!(m.ends_with("\"all\":true,\"tables\":[]}"), "{m}");
    }

    #[test]
    fn resume_continues_the_position_another_worker_left_off() {
        let mut f = Feed::new("d", 200, "aaaaaaaaaaaaaaaa".to_string());
        f.resume("bbbbbbbbbbbbbbbb".to_string(), 7);
        let m = f.next_message(&Tables::All);
        assert!(m.contains("\"epoch\":\"bbbbbbbbbbbbbbbb\",\"seq\":8,"), "{m}");
        assert_eq!(f.seq(), 8);
    }

    #[test]
    fn a_fresh_epoch_starts_at_seq_one() {
        let mut f = Feed::new("d", 200, "aaaaaaaaaaaaaaaa".to_string());
        f.resume("cccccccccccccccc".to_string(), 0);
        let m = f.next_message(&Tables::All);
        assert!(m.contains("\"epoch\":\"cccccccccccccccc\",\"seq\":1,"), "{m}");
    }

    #[test]
    fn names_with_quotes_and_control_characters_are_escaped() {
        let mut f = Feed::new("d\"b", 200, "0000000000000000".to_string());
        let m = f.next_message(&Tables::Named(vec!["public.\"we\\ird\ttable\"".to_string()]));
        assert!(m.contains("\"db\":\"d\\\"b\""), "{m}");
        assert!(m.contains("\"public.\\\"we\\\\ird\\ttable\\\"\""), "{m}");
    }

    #[test]
    fn resolve_sorts_and_dedups_and_includes_ancestors() {
        let found = vec![
            (3, "public.orders_2024".to_string()),
            (1, "public.company".to_string()),
            (2, "public.orders".to_string()),
        ];
        assert_eq!(
            resolve(&set(&[1, 3]), &found),
            Tables::Named(vec![
                "public.company".to_string(),
                "public.orders".to_string(),
                "public.orders_2024".to_string()
            ])
        );
    }

    #[test]
    fn resolve_with_nothing_changed_is_an_empty_heartbeat() {
        assert_eq!(resolve(&set(&[]), &[]), Tables::Named(vec![]));
    }

    #[test]
    fn a_relid_that_does_not_resolve_is_all_not_an_omission() {
        let found = vec![(1, "public.a".to_string())];
        assert_eq!(resolve(&set(&[1, 2]), &found), Tables::All);
    }

    #[test]
    fn more_than_the_cap_is_all() {
        let ids: BTreeSet<u32> = (1..=(MAX_TABLES as u32 + 1)).collect();
        let found: Vec<(u32, String)> = ids.iter().map(|i| (*i, format!("public.t{i}"))).collect();
        assert_eq!(resolve(&ids, &found), Tables::All);
        let ids: BTreeSet<u32> = (1..=(MAX_TABLES as u32)).collect();
        let found: Vec<(u32, String)> = ids.iter().map(|i| (*i, format!("public.t{i}"))).collect();
        assert!(matches!(resolve(&ids, &found), Tables::Named(n) if n.len() == MAX_TABLES));
    }

    #[test]
    fn channel_is_scoped_by_the_tenant() {
        assert_eq!(channel_for(""), Some("supacache:table_changes".to_string()));
        assert_eq!(channel_for("ta"), Some("ta:supacache:table_changes".to_string()));
        assert_eq!(channel_for("a:b"), None);
    }

    #[test]
    fn epoch_is_sixteen_lowercase_hex() {
        assert_eq!(
            epoch_text([0x9f, 0x2c, 0x4a, 0x1b, 0x7e, 0x3d, 0x5c, 0x60]),
            "9f2c4a1b7e3d5c60"
        );
    }
}
