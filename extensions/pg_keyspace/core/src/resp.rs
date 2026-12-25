//! Minimal RESP2/RESP3 codec — enough for `ioredis`/`go-redis`/`redis-benchmark`
//! to drive pg_keyspace unmodified. Parses the array-of-bulk-strings request form
//! (what all real clients send) plus inline commands (for `redis-cli`/telnet),
//! and provides the reply encoders. The request grammar is identical in both
//! protocols; the RESP3 encoders (`null`/`map_header`/`set_header`/`push_header`/
//! `double`/`boolean`) take the connection's protocol and fall back to the RESP2
//! wire form when it is not on RESP3.

/// Default for the largest bulk string this server will accept, overridden at
/// run time by `pg_keyspace.max_value_bytes`.
///
/// Matches Valkey/Redis `proto-max-bulk-len`, so a client that works against
/// them works here. The practical bound is the store arena, not this: a value
/// still has to fit in shared memory to be served, exactly as it has to fit in
/// `maxmemory` under Valkey. A write the arena cannot hold is refused with the
/// standard OOM error rather than acknowledged.
pub const DEFAULT_MAX_BULK_LEN: usize = 512 * 1024 * 1024;

/// Largest number of arguments in one command. Bounds `args` growth (and the
/// buffering that a huge announced array would otherwise force) so a hostile
/// client cannot exhaust memory with a header alone.
pub const MAX_MULTIBULK_LEN: i64 = 1024 * 1024;

/// Longest line this server will wait for the end of: an inline command, or the
/// `*<n>` / `$<n>` header in front of a RESP one. A line announces no length, so
/// without this a client that never sends a newline is buffered for as long as it
/// keeps sending. Valkey/Redis stop at 64 KiB (`PROTO_INLINE_MAX_SIZE`); this is
/// larger because inline commands past that have always worked here, a 64 KiB
/// `PUBLISH` through `redis-cli --pipe` among them.
pub const MAX_LINE_LEN: usize = 1024 * 1024;

/// Largest whole command, headers included. Matches the Valkey/Redis
/// `client-query-buffer-limit` default. The argument count and the argument
/// length are each bounded on their own, but their product is not.
pub const MAX_REQUEST_LEN: usize = 1024 * 1024 * 1024;

/// What a connection that has not logged in may send, on a server that requires
/// AUTH. The same figures as Valkey/Redis: room for `HELLO 3 AUTH user secret
/// SETNAME name`, and for a token used as a password.
pub const UNAUTH_MAX_ARGS: i64 = 10;
pub const UNAUTH_MAX_BULK_LEN: usize = 16 * 1024;
pub const UNAUTH_MAX_LINE_LEN: usize = 64 * 1024;

/// How large a command [`parse`] accepts. Past any of these it answers
/// [`Parse::Error`] on what was announced, before the payload is buffered.
#[derive(Clone, Copy)]
pub struct Limits {
    pub max_args: i64,
    pub max_bulk: usize,
    pub max_line: usize,
    pub max_request: usize,
}

impl Limits {
    /// For a client allowed to run commands. `max_bulk` is
    /// `pg_keyspace.max_value_bytes`; a value that large always fits in a request.
    pub fn new(max_bulk: usize) -> Limits {
        Limits {
            max_args: MAX_MULTIBULK_LEN,
            max_bulk,
            max_line: MAX_LINE_LEN,
            max_request: MAX_REQUEST_LEN.max(max_bulk.saturating_add(MAX_LINE_LEN)),
        }
    }

    /// For a client that has yet to AUTH.
    pub fn unauthenticated(max_bulk: usize) -> Limits {
        Limits {
            max_args: UNAUTH_MAX_ARGS,
            max_bulk: max_bulk.min(UNAUTH_MAX_BULK_LEN),
            max_line: UNAUTH_MAX_LINE_LEN,
            ..Limits::new(max_bulk)
        }
    }
}

/// Result of trying to parse one request from the front of `buf`.
pub enum Parse {
    /// A full command: `args` holds (start,end) byte ranges into `buf`;
    /// `consumed` bytes should be dropped from the front.
    Complete { consumed: usize },
    /// Need more bytes; caller should read more and retry.
    Incomplete,
    /// Protocol error; caller should close the connection.
    Error,
}

/// Parse one command, appending argument byte-ranges into `args`.
pub fn parse(buf: &[u8], args: &mut Vec<(usize, usize)>, limits: Limits) -> Parse {
    args.clear();
    if buf.is_empty() {
        return Parse::Incomplete;
    }
    if buf[0] == b'*' {
        parse_array(buf, args, limits)
    } else {
        parse_inline(buf, args, limits.max_line)
    }
}

fn parse_array(buf: &[u8], args: &mut Vec<(usize, usize)>, limits: Limits) -> Parse {
    let mut pos = 0;
    let (n, adv) = match read_int_line(&buf[pos..], limits.max_line) {
        IntLine::Ok(v, a) => (v, a),
        IntLine::NeedMore => return Parse::Incomplete,
        IntLine::Bad => return Parse::Error,
    };
    if n < 0 || n > limits.max_args {
        return Parse::Error;
    }
    pos += adv;
    for _ in 0..n {
        if pos >= buf.len() {
            return Parse::Incomplete;
        }
        if buf[pos] != b'$' {
            return Parse::Error;
        }
        let (len, adv) = match read_int_line(&buf[pos..], limits.max_line) {
            IntLine::Ok(v, a) => (v, a),
            IntLine::NeedMore => return Parse::Incomplete,
            IntLine::Bad => return Parse::Error,
        };
        // Reject on the announced length, before buffering the payload: an
        // oversized bulk string must not be accepted (it would desynchronise
        // the persistence ring) and must not be buffered either (announcing a
        // huge length is otherwise a memory-exhaustion vector, since the
        // connection would keep reading until the bytes arrived).
        if len < 0 || len as usize > limits.max_bulk {
            return Parse::Error;
        }
        pos += adv;
        let end = pos + len as usize;
        if end > limits.max_request {
            return Parse::Error;
        }
        if end + 2 > buf.len() {
            return Parse::Incomplete;
        }
        if &buf[end..end + 2] != b"\r\n" {
            return Parse::Error;
        }
        args.push((pos, end));
        pos = end + 2;
    }
    Parse::Complete { consumed: pos }
}

fn parse_inline(buf: &[u8], args: &mut Vec<(usize, usize)>, max_line: usize) -> Parse {
    let nl = match buf.iter().position(|&c| c == b'\n') {
        Some(i) if i <= max_line => i,
        None if buf.len() <= max_line => return Parse::Incomplete,
        _ => return Parse::Error,
    };
    let line_end = if nl > 0 && buf[nl - 1] == b'\r' {
        nl - 1
    } else {
        nl
    };
    let mut i = 0;
    while i < line_end {
        while i < line_end && buf[i] == b' ' {
            i += 1;
        }
        let start = i;
        while i < line_end && buf[i] != b' ' {
            i += 1;
        }
        if i > start {
            args.push((start, i));
        }
    }
    Parse::Complete { consumed: nl + 1 }
}

/// Parse `<prefix><int>\r\n` starting at buf[0] (prefix already at [0]).
/// Outcome of reading a `<prefix><number>\r\n` header line.
///
/// "Not yet" and "never" have to be different answers. Collapsing them makes a
/// malformed header look like a short read, so the connection sits waiting for
/// bytes that cannot fix it while the client waits for a reply that never comes.
enum IntLine {
    /// Value, and bytes consumed including the CRLF.
    Ok(i64, usize),
    /// The line has not arrived in full yet.
    NeedMore,
    /// The line is present and is not a number.
    Bad,
}

/// Read one `<prefix><number>\r\n` line.
///
/// The accumulation is checked because the digits come off the wire: a client
/// is free to send twenty of them, and `val * 10` on an i64 either panics in a
/// debug build or wraps in a release one, handing the caller a length nobody
/// sent and no client could have sent.
fn read_int_line(buf: &[u8], max_line: usize) -> IntLine {
    let nl = match buf.iter().position(|&c| c == b'\n') {
        Some(n) => n,
        None if buf.len() <= max_line => return IntLine::NeedMore,
        None => return IntLine::Bad,
    };
    if nl < 2 || buf[nl - 1] != b'\r' {
        return IntLine::Bad;
    }
    let mut val: i64 = 0;
    let mut neg = false;
    let mut i = 1; // skip prefix byte
    if i < nl - 1 && buf[i] == b'-' {
        neg = true;
        i += 1;
    }
    if i >= nl - 1 {
        return IntLine::Bad; // a prefix with no digits behind it
    }
    while i < nl - 1 {
        let c = buf[i];
        if !c.is_ascii_digit() {
            return IntLine::Bad;
        }
        val = match val
            .checked_mul(10)
            .and_then(|v| v.checked_add((c - b'0') as i64))
        {
            Some(v) => v,
            None => return IntLine::Bad,
        };
        i += 1;
    }
    IntLine::Ok(if neg { -val } else { val }, nl + 1)
}

// ---- reply encoders (append into an output buffer) -----------------------

pub fn simple(out: &mut Vec<u8>, s: &str) {
    out.push(b'+');
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

pub fn error(out: &mut Vec<u8>, s: &str) {
    out.push(b'-');
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

pub fn integer(out: &mut Vec<u8>, n: i64) {
    out.push(b':');
    write_int(out, n);
    out.extend_from_slice(b"\r\n");
}

pub fn bulk(out: &mut Vec<u8>, b: &[u8]) {
    out.push(b'$');
    write_int(out, b.len() as i64);
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(b);
    out.extend_from_slice(b"\r\n");
}

pub fn nil(out: &mut Vec<u8>) {
    out.extend_from_slice(b"$-1\r\n");
}

/// A null array (`*-1`), distinct from an empty array — used by EXEC when a
/// WATCHed key changed, so the transaction is aborted.
pub fn nil_array(out: &mut Vec<u8>) {
    out.extend_from_slice(b"*-1\r\n");
}

// ---- RESP3 ----------------------------------------------------------------
// RESP2 and RESP3 share bulk/integer/simple/error/array verbatim; only these
// reply shapes differ. Each takes the connection's protocol so one call site
// serves both: on a RESP2 connection they fall back to the RESP2 wire form
// (which is what every client understood before HELLO 3).

/// Null: RESP3 `_`, RESP2 `$-1` (both accepted by lenient clients).
pub fn null(out: &mut Vec<u8>, resp3: bool) {
    if resp3 {
        out.extend_from_slice(b"_\r\n");
    } else {
        out.extend_from_slice(b"$-1\r\n");
    }
}

/// Map header of `pairs` field/value pairs: RESP3 `%pairs`, RESP2 `*2*pairs`
/// (a flat array). The caller emits 2×`pairs` elements either way.
pub fn map_header(out: &mut Vec<u8>, pairs: usize, resp3: bool) {
    if resp3 {
        out.push(b'%');
        write_int(out, pairs as i64);
        out.extend_from_slice(b"\r\n");
    } else {
        array_header(out, pairs * 2);
    }
}

/// Set header of `n` members: RESP3 `~n`, RESP2 `*n`.
pub fn set_header(out: &mut Vec<u8>, n: usize, resp3: bool) {
    if resp3 {
        out.push(b'~');
        write_int(out, n as i64);
        out.extend_from_slice(b"\r\n");
    } else {
        array_header(out, n);
    }
}

/// Push header of `n` elements (out-of-band: pub/sub messages, invalidations):
/// RESP3 `>n`, RESP2 `*n`.
pub fn push_header(out: &mut Vec<u8>, n: usize, resp3: bool) {
    if resp3 {
        out.push(b'>');
        write_int(out, n as i64);
        out.extend_from_slice(b"\r\n");
    } else {
        array_header(out, n);
    }
}

/// A double: RESP3 `,<v>` (with `inf`/`-inf`/`nan`), RESP2 a bulk string. `text`
/// is the already-formatted number (e.g. `aggr::fmt_score`).
pub fn double(out: &mut Vec<u8>, text: &str, resp3: bool) {
    if resp3 {
        out.push(b',');
        out.extend_from_slice(text.as_bytes());
        out.extend_from_slice(b"\r\n");
    } else {
        bulk(out, text.as_bytes());
    }
}

/// A boolean: RESP3 `#t`/`#f`, RESP2 integer `:1`/`:0`.
pub fn boolean(out: &mut Vec<u8>, v: bool, resp3: bool) {
    if resp3 {
        out.extend_from_slice(if v { b"#t\r\n" } else { b"#f\r\n" });
    } else {
        integer(out, if v { 1 } else { 0 });
    }
}

pub fn array_header(out: &mut Vec<u8>, n: usize) {
    out.push(b'*');
    write_int(out, n as i64);
    out.extend_from_slice(b"\r\n");
}

fn write_int(out: &mut Vec<u8>, n: i64) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    let neg = n < 0;
    let mut u = if neg {
        (n as i128).unsigned_abs() as u64
    } else {
        n as u64
    };
    if u == 0 {
        out.push(b'0');
        return;
    }
    while u > 0 {
        i -= 1;
        buf[i] = b'0' + (u % 10) as u8;
        u /= 10;
    }
    if neg {
        i -= 1;
        buf[i] = b'-';
    }
    out.extend_from_slice(&buf[i..]);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(out: &[u8]) -> String {
        String::from_utf8_lossy(out).into_owned()
    }

    #[test]
    fn resp3_types_differ_from_resp2() {
        // null
        let (mut a, mut b) = (Vec::new(), Vec::new());
        null(&mut a, true);
        null(&mut b, false);
        assert_eq!(s(&a), "_\r\n");
        assert_eq!(s(&b), "$-1\r\n");

        // map header: RESP3 %n, RESP2 flat *2n
        let (mut a, mut b) = (Vec::new(), Vec::new());
        map_header(&mut a, 2, true);
        map_header(&mut b, 2, false);
        assert_eq!(s(&a), "%2\r\n");
        assert_eq!(s(&b), "*4\r\n");

        // set header: RESP3 ~n, RESP2 *n
        let (mut a, mut b) = (Vec::new(), Vec::new());
        set_header(&mut a, 3, true);
        set_header(&mut b, 3, false);
        assert_eq!(s(&a), "~3\r\n");
        assert_eq!(s(&b), "*3\r\n");

        // push header: RESP3 >n, RESP2 *n
        let (mut a, mut b) = (Vec::new(), Vec::new());
        push_header(&mut a, 2, true);
        push_header(&mut b, 2, false);
        assert_eq!(s(&a), ">2\r\n");
        assert_eq!(s(&b), "*2\r\n");

        // double: RESP3 ,v, RESP2 bulk string
        let (mut a, mut b) = (Vec::new(), Vec::new());
        double(&mut a, "1.5", true);
        double(&mut b, "1.5", false);
        assert_eq!(s(&a), ",1.5\r\n");
        assert_eq!(s(&b), "$3\r\n1.5\r\n");

        // boolean: RESP3 #t/#f, RESP2 :1/:0
        let (mut a, mut b) = (Vec::new(), Vec::new());
        boolean(&mut a, true, true);
        boolean(&mut b, true, false);
        assert_eq!(s(&a), "#t\r\n");
        assert_eq!(s(&b), ":1\r\n");
    }

    /// An announced bulk length over the cap is rejected on the header, before
    /// the payload is buffered. Rejecting late would still be a memory
    /// exhaustion vector, because the connection would keep reading until the
    /// announced bytes arrived; rejecting by truncation would desynchronise
    /// the persistence ring (see `ring::MAX_REC_VAL`).
    #[test]
    fn oversized_bulk_length_is_rejected_on_the_header() {
        let mut args = Vec::new();
        // Announce one byte over the cap, and send no payload at all: the
        // decision must not depend on having the bytes.
        let over = DEFAULT_MAX_BULK_LEN + 1;
        let req = format!("*2\r\n$3\r\nSET\r\n${over}\r\n");
        assert!(
            matches!(parse(req.as_bytes(), &mut args, Limits::new(DEFAULT_MAX_BULK_LEN)), Parse::Error),
            "a bulk length of {over} must be refused without buffering it"
        );

        // At the cap it is accepted as a well-formed header and simply needs
        // more bytes, so the limit is inclusive and off-by-one free.
        let at = DEFAULT_MAX_BULK_LEN;
        let req = format!("*2\r\n$3\r\nSET\r\n${at}\r\n");
        assert!(matches!(parse(req.as_bytes(), &mut args, Limits::new(DEFAULT_MAX_BULK_LEN)), Parse::Incomplete));
    }

    /// A huge announced argument count is refused too, so `args` growth and
    /// the buffering it would force are both bounded.
    #[test]
    fn oversized_multibulk_count_is_rejected() {
        let mut args = Vec::new();
        let over = MAX_MULTIBULK_LEN + 1;
        let req = format!("*{over}\r\n");
        assert!(matches!(parse(req.as_bytes(), &mut args, Limits::new(DEFAULT_MAX_BULK_LEN)), Parse::Error));
    }

    /// Ordinary commands are unaffected by the caps.
    #[test]
    fn normal_command_still_parses_under_the_caps() {
        let mut args = Vec::new();
        match parse(
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nhi\r\n",
            &mut args,
            Limits::new(DEFAULT_MAX_BULK_LEN),
        ) {
            Parse::Complete { consumed } => {
                // *3\r\n $3\r\nSET\r\n $1\r\nk\r\n $2\r\nhi\r\n
                assert_eq!(consumed, 28);
                assert_eq!(args.len(), 3);
            }
            _ => panic!("a normal SET must still parse"),
        }
    }
}

/// Randomised protocol tests.
///
/// The parser reads lengths straight off the wire and indexes a buffer with
/// them, so the interesting failures are not "rejects a valid command" but
/// "accepts something it should not" and "indexes past the end". Both are
/// reached by inputs nobody writes by hand, which is what these generate.
#[cfg(test)]
mod fuzz {
    use super::*;

    /// Deterministic xorshift, so a failure is reproducible from the seed
    /// printed in the assertion rather than only on the run that found it.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
        fn byte(&mut self) -> u8 {
            (self.next() & 0xff) as u8
        }
    }

    /// Bytes that sit on the parser's edges: terminators, sign characters, and
    /// the digits that build an overflowing length.
    const NASTY: &[u8] = b"*$\r\n+-:0123456789 \t\0";

    fn gen(rng: &mut Rng) -> Vec<u8> {
        let n = rng.below(96);
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            // Mostly protocol-shaped bytes, sometimes arbitrary ones, so the
            // generator spends its time near the grammar rather than far from it.
            if rng.below(4) == 0 {
                v.push(rng.byte());
            } else {
                v.push(NASTY[rng.below(NASTY.len())]);
            }
        }
        v
    }

    fn check_ranges(buf: &[u8], args: &[(usize, usize)], consumed: usize, seed: u64) {
        assert!(consumed <= buf.len(), "consumed past the buffer (seed {seed})");
        for &(s, e) in args {
            assert!(s <= e, "inverted range {s}..{e} (seed {seed})");
            assert!(e <= buf.len(), "range end {e} past buffer {} (seed {seed})", buf.len());
            assert!(e <= consumed, "range end {e} past consumed {consumed} (seed {seed})");
        }
    }

    #[test]
    fn arbitrary_input_never_panics_and_never_points_out_of_bounds() {
        let mut rng = Rng(0x9E3779B97F4A7C15);
        let mut args = Vec::new();
        for _ in 0..20_000 {
            let seed = rng.0;
            let buf = gen(&mut rng);
            if let Parse::Complete { consumed } = parse(&buf, &mut args, Limits::new(DEFAULT_MAX_BULK_LEN)) {
                check_ranges(&buf, &args, consumed, seed);
            }
        }
    }

    #[test]
    fn a_truncated_command_is_never_complete() {
        // The streaming contract: the parser sees whatever has arrived so far,
        // so a prefix of a complete command must ask for more rather than
        // report a command the sender never finished.
        let mut rng = Rng(0x2545F4914F6CDD1D);
        let mut args = Vec::new();
        for _ in 0..4_000 {
            let seed = rng.0;
            let buf = gen(&mut rng);
            let full = parse(&buf, &mut args, Limits::new(DEFAULT_MAX_BULK_LEN));
            if let Parse::Complete { consumed } = full {
                for cut in 0..consumed {
                    match parse(&buf[..cut], &mut args, Limits::new(DEFAULT_MAX_BULK_LEN)) {
                        Parse::Complete { consumed: c2 } => panic!(
                            "prefix of {cut} bytes parsed as complete ({c2}) when the \
                             whole command needs {consumed} (seed {seed}): {:?}",
                            &buf[..consumed]
                        ),
                        Parse::Incomplete | Parse::Error => {}
                    }
                }
            }
        }
    }

    #[test]
    fn trailing_bytes_do_not_change_the_command_in_front_of_them() {
        // A pipelined client sends several commands in one packet. Parsing must
        // depend only on the first command's own bytes.
        let mut rng = Rng(0x1D872E4A9C6F1B3F);
        let (mut a1, mut a2) = (Vec::new(), Vec::new());
        for _ in 0..4_000 {
            let seed = rng.0;
            let buf = gen(&mut rng);
            if let Parse::Complete { consumed } = parse(&buf, &mut a1, Limits::new(DEFAULT_MAX_BULK_LEN)) {
                let first = a1.clone();
                let mut longer = buf[..consumed].to_vec();
                longer.extend_from_slice(&gen(&mut rng));
                match parse(&longer, &mut a2, Limits::new(DEFAULT_MAX_BULK_LEN)) {
                    Parse::Complete { consumed: c2 } => {
                        assert_eq!(c2, consumed, "consumed changed (seed {seed})");
                        assert_eq!(a2, first, "args changed (seed {seed})");
                    }
                    other => panic!(
                        "appending bytes made a complete command un-parseable: {:?} (seed {seed})",
                        match other {
                            Parse::Incomplete => "Incomplete",
                            _ => "Error",
                        }
                    ),
                }
            }
        }
    }

    #[test]
    fn a_bulk_longer_than_the_limit_is_refused() {
        // The limit is what stops a hostile length allocating the process to
        // death, so it has to be enforced on the header, before the body.
        let mut args = Vec::new();
        let over = format!("*1\r\n${}\r\n", 1024 + 1);
        assert!(matches!(
            parse(over.as_bytes(), &mut args, Limits::new(1024)),
            Parse::Error
        ));
        // The boundary itself stays acceptable: a length equal to the limit is
        // legal and merely incomplete until its body arrives.
        let at = format!("*1\r\n${}\r\n", 1024);
        assert!(matches!(
            parse(at.as_bytes(), &mut args, Limits::new(1024)),
            Parse::Incomplete
        ));
    }

    #[test]
    fn a_line_that_never_ends_is_refused() {
        let mut args = Vec::new();
        for limits in [Limits::new(1024), Limits::unauthenticated(1024)] {
            let max = limits.max_line;
            for prefix in ["", "*", "*1\r\n$"] {
                let mut buf = prefix.as_bytes().to_vec();
                buf.resize(prefix.len() + max - 1, b'1');
                assert!(
                    matches!(parse(&buf, &mut args, limits), Parse::Incomplete),
                    "{prefix:?} refused below {max}"
                );
                buf.resize(prefix.len() + max + 1, b'1');
                assert!(
                    matches!(parse(&buf, &mut args, limits), Parse::Error),
                    "{prefix:?} still waiting past {max}"
                );
            }
            // The answer does not depend on whether the newline came with the rest.
            let mut line = vec![b'a'; max + 1];
            line.push(b'\n');
            assert!(matches!(parse(&line, &mut args, limits), Parse::Error));
        }
    }

    #[test]
    fn a_command_whose_arguments_add_up_past_the_limit_is_refused() {
        let mut args = Vec::new();
        let limits = Limits { max_request: 100, ..Limits::new(64) };
        let one = format!("$60\r\n{}\r\n", "v".repeat(60));
        let fits = format!("*1\r\n{one}");
        assert!(matches!(parse(fits.as_bytes(), &mut args, limits), Parse::Complete { .. }));
        // Refused on the second header, before its body arrives.
        let over = format!("*2\r\n{one}$60\r\n");
        assert!(matches!(parse(over.as_bytes(), &mut args, limits), Parse::Error));
    }

    #[test]
    fn a_multibulk_count_past_the_limit_is_refused() {
        let mut args = Vec::new();
        let over = format!("*{}\r\n", MAX_MULTIBULK_LEN + 1);
        assert!(matches!(
            parse(over.as_bytes(), &mut args, Limits::new(DEFAULT_MAX_BULK_LEN)),
            Parse::Error
        ));
    }

    #[test]
    fn lengths_that_overflow_are_refused_rather_than_wrapping() {
        let mut args = Vec::new();
        for text in [
            "*1\r\n$99999999999999999999\r\n",
            "*99999999999999999999\r\n",
            "*1\r\n$-9223372036854775808\r\n",
        ] {
            match parse(text.as_bytes(), &mut args, Limits::new(DEFAULT_MAX_BULK_LEN)) {
                Parse::Error | Parse::Incomplete => {}
                Parse::Complete { consumed } => {
                    check_ranges(text.as_bytes(), &args, consumed, 0);
                    panic!("{text:?} parsed as a complete command");
                }
            }
        }
    }
}

/// Parse an integer argument the way Redis's `string2ll` does: an optional `-`,
/// then digits, with no leading `+`, no leading zeros (`08` is not 8), no
/// surrounding whitespace and no overflow.
///
/// Stricter than `str::parse`, deliberately, and the difference is not cosmetic.
/// `str::parse` accepts `+5`, `05` and `-0`; a real Redis refuses all three. A
/// client that sends `INCRBY n 05` — a zero-padded id, a formatted string, a
/// value out of a spreadsheet column — is told its argument is wrong by Redis
/// and would be silently obeyed here.
///
/// NOT for float arguments. Redis parses those with `strtod`, which *does*
/// accept `+1`, so `ZADD z +1 m` is legal there and must stay legal here.
/// Applying this to a score would create a new divergence while fixing one.
pub fn arg_int(arg: &[u8]) -> Option<i64> {
    let (neg, digits) = match arg.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, arg),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    // "0" alone is the only string that may start with a zero, and "-0" is not
    // one of them.
    if digits[0] == b'0' && (digits.len() > 1 || neg) {
        return None;
    }
    std::str::from_utf8(arg).ok()?.parse::<i64>().ok()
}

/// `arg_int` for an argument that must also be non-negative, as a `usize`.
///
/// The bound belongs here rather than in a cast at the call site: `as usize` on
/// a negative `i64` wraps to something enormous, so a count or an offset that
/// Redis rejects would become a gigantic allocation rather than an error.
pub fn arg_uint(arg: &[u8]) -> Option<usize> {
    match arg_int(arg) {
        Some(n) if n >= 0 => Some(n as usize),
        _ => None,
    }
}
