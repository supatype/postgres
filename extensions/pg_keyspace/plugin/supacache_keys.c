/*
 * supacache_keys: a KEYS-ONLY logical decoding output plugin for the Mode B
 * row cache (pg_keyspace).
 *
 * The invalidation worker must learn *which* cached rows changed, and nothing
 * else. WAL carries full column values; a decoding plugin that emitted them
 * would put unmasked, pre-policy data into a second channel, exactly the
 * "decoding worker stores WAL values" hazard. This plugin is the structural
 * answer: for each INSERT/UPDATE/DELETE it reads ONLY the replica identity key
 * columns and emits one line
 *
 *     <I|U|D> <relid> <hexpk> [<hexpk> ...]
 *
 * No other column is ever read from the tuple, so no column value can leave the
 * plugin: the guarantee holds by construction, not by the worker's discipline.
 * The cache is keyed by (relid, canonical pk), where the canonical pk is the pk
 * column type's output-function text (so int, uuid, text and so on all work); it
 * is emitted hex-encoded so an arbitrary-byte value survives the line format.
 * One hex token per replica-identity column, in ascending attnum order.
 *
 * A change that cannot be keyed (the table has no replica identity, the old
 * tuple was not logged, a key column is NULL) is emitted as `<I|U|D> <relid>`
 * with no key parts. The row cache ignores such a line; the worker's table-change
 * feed counts it, so a write to a table with no primary key is still announced.
 *
 * TRUNCATE is emitted as `T <relid>`, one line per truncated relation.
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "catalog/pg_type.h"
#include "replication/logical.h"
#include "replication/output_plugin.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/relcache.h"

PG_MODULE_MAGIC;

extern void _PG_output_plugin_init(OutputPluginCallbacks *cb);

static void cb_startup(LogicalDecodingContext *ctx, OutputPluginOptions *opt,
                       bool is_init);
static void cb_begin(LogicalDecodingContext *ctx, ReorderBufferTXN *txn);
static void cb_commit(LogicalDecodingContext *ctx, ReorderBufferTXN *txn,
                      XLogRecPtr commit_lsn);
static void cb_change(LogicalDecodingContext *ctx, ReorderBufferTXN *txn,
                      Relation relation, ReorderBufferChange *change);
static void cb_truncate(LogicalDecodingContext *ctx, ReorderBufferTXN *txn,
                        int nrelations, Relation relations[],
                        ReorderBufferChange *change);

/*
 * A reorder-buffer change's tuple, as a HeapTuple, across server versions.
 *
 * PG17 removed ReorderBufferTupleBuf and stores HeapTuples directly; earlier
 * versions hand back the wrapper, with the HeapTupleData inside it.
 */
#if PG_VERSION_NUM >= 170000
#define RBTUP(x) (x)
#else
#define RBTUP(x) ((x) != NULL ? &((x)->tuple) : NULL)
#endif

void
_PG_output_plugin_init(OutputPluginCallbacks *cb)
{
    cb->startup_cb = cb_startup;
    cb->begin_cb = cb_begin;
    cb->change_cb = cb_change;
    cb->truncate_cb = cb_truncate;
    cb->commit_cb = cb_commit;
}

static void
cb_startup(LogicalDecodingContext *ctx, OutputPluginOptions *opt, bool is_init)
{
    opt->output_type = OUTPUT_PLUGIN_TEXTUAL_OUTPUT;
    opt->receive_rewrites = false;
}

/* Transaction framing carries no keys, so it emits nothing. */
static void
cb_begin(LogicalDecodingContext *ctx, ReorderBufferTXN *txn)
{
}

static void
cb_commit(LogicalDecodingContext *ctx, ReorderBufferTXN *txn,
          XLogRecPtr commit_lsn)
{
}

static void
cb_change(LogicalDecodingContext *ctx, ReorderBufferTXN *txn,
          Relation relation, ReorderBufferChange *change)
{
    Bitmapset  *idattrs;
    HeapTuple   keytuple = NULL;
    TupleDesc   tupdesc;
    Form_pg_attribute att;
    int         attno;
    bool        isnull;
    Datum       d;
    Oid         outoid;
    bool        isvarlena;
    char       *canon;
    int         i;
    char        action;
    StringInfoData parts;
    int         bmsiter;
    int         nparts = 0;

    /* The tuple that carries the replica-identity key for this change.
     *
     * PG17 removed ReorderBufferTupleBuf and made these fields plain HeapTuples;
     * PG16 and earlier wrap the tuple, with the HeapTupleData inside it. Reading
     * the wrapper as a HeapTuple does not fail loudly -- heap_getattr walks
     * whatever the pointer lands on -- so on PG16 this segfaulted the decoding
     * backend, and with the invalidation worker enabled that became a crash loop
     * the cluster never recovered from (#90).
     */
    switch (change->action)
    {
        case REORDER_BUFFER_CHANGE_INSERT:
            keytuple = RBTUP(change->data.tp.newtuple);
            action = 'I';
            break;
        case REORDER_BUFFER_CHANGE_UPDATE:
            /* old-key is present only when the key changed; else it's in new */
            keytuple = change->data.tp.oldtuple
                           ? RBTUP(change->data.tp.oldtuple)
                           : RBTUP(change->data.tp.newtuple);
            action = 'U';
            break;
        case REORDER_BUFFER_CHANGE_DELETE:
            keytuple = RBTUP(change->data.tp.oldtuple);
            action = 'D';
            break;
        default:
            return;
    }

    initStringInfo(&parts);

    /* The replica-identity key columns -- the ONLY columns we ever read.
     *
     * Emitted in ASCENDING ATTNUM order, which is the order bms_next_member
     * walks. That ordering is load-bearing for a composite key: the planner
     * composes its lookup key from the attnums the registration stores, also
     * ascending, so the two sides agree without either having to describe its
     * ordering to the other. Index-column order would NOT work -- a primary key
     * declared (b, a) has indkey [b, a] but attnums [a, b] -- so neither side
     * may use it.
     *
     * A change whose key cannot be read (no replica identity, no old tuple, a
     * NULL or system-column key) still names its table: the line is then
     * `<action> <relid>` with no key parts. The row cache cannot key such a row,
     * but the table-change feed must still count the write.
     */
    if (keytuple != NULL)
    {
        idattrs = RelationGetIndexAttrBitmap(relation, INDEX_ATTR_BITMAP_IDENTITY_KEY);
        tupdesc = RelationGetDescr(relation);
        bmsiter = -1;
        while ((bmsiter = bms_next_member(idattrs, bmsiter)) >= 0)
        {
            attno = bmsiter + FirstLowInvalidHeapAttributeNumber;
            if (attno <= 0)
            {
                /* a system column in the identity: not something we can key by */
                nparts = -1;
                break;
            }
            att = TupleDescAttr(tupdesc, attno - 1);
            d = heap_getattr(keytuple, attno, tupdesc, &isnull);
            if (isnull)
            {
                /* a NULL key column cannot identify a row */
                nparts = -1;
                break;
            }

            /* Canonical pk part = the column type's output-function text --
             * identical to what the planner hook and rowcache_put/refill
             * compute, so all sides agree. */
            getTypeOutputInfo(att->atttypid, &outoid, &isvarlena);
            canon = OidOutputFunctionCall(outoid, d);
            if (nparts > 0)
                appendStringInfoChar(&parts, ' ');
            /* hex-encode each part so spaces/newlines/etc. survive the line
             * format, and so the parts stay separable by whitespace however
             * they print */
            for (i = 0; canon[i] != '\0'; i++)
                appendStringInfo(&parts, "%02x", (unsigned char) canon[i]);
            pfree(canon);
            nparts++;
        }
        bms_free(idattrs);
    }

    OutputPluginPrepareWrite(ctx, true);
    if (nparts > 0)
        appendStringInfo(ctx->out, "%c %u %s", action, RelationGetRelid(relation),
                         parts.data);
    else
        appendStringInfo(ctx->out, "%c %u", action, RelationGetRelid(relation));
    OutputPluginWrite(ctx, true);
    pfree(parts.data);
}

/*
 * TRUNCATE removes every row of each listed relation without a per-row change,
 * so no keyed line could ever drop the cached rows. One line per relation,
 * `T <relid>`, tells the worker to drop everything cached for that relation.
 */
static void
cb_truncate(LogicalDecodingContext *ctx, ReorderBufferTXN *txn,
            int nrelations, Relation relations[], ReorderBufferChange *change)
{
    int         i;

    for (i = 0; i < nrelations; i++)
    {
        OutputPluginPrepareWrite(ctx, true);
        appendStringInfo(ctx->out, "T %u", RelationGetRelid(relations[i]));
        OutputPluginWrite(ctx, true);
    }
}
