#ifndef SUPATYPE_MASK_H
#define SUPATYPE_MASK_H

// pragmas needed to pass compiling with -Wextra
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#pragma GCC diagnostic ignored "-Wsign-compare"

#include <postgres.h>

#include <access/relation.h>
#include <access/table.h>
#include <access/transam.h>
#include <access/xact.h>
#include <catalog/namespace.h>
#include <catalog/objectaddress.h>
#include <catalog/pg_class.h>
#include <catalog/pg_collation.h>
#include <catalog/pg_proc.h>
#include <catalog/pg_type.h>
#include <commands/seclabel.h>
#include <fmgr.h>
#include <lib/stringinfo.h>
#include <miscadmin.h>
#include <nodes/bitmapset.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <nodes/parsenodes.h>
#include <nodes/value.h>
#include <optimizer/optimizer.h>
#include <optimizer/planner.h>
#include <parser/parse_func.h>
#include <parser/parsetree.h>
#include <rewrite/rewriteHandler.h>
#include <rewrite/rewriteManip.h>
#include <tcop/utility.h>
#include <utils/acl.h>
#include <utils/builtins.h>
#include <utils/guc.h>
#include <utils/hsearch.h>
#include <utils/inval.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/plancache.h>
#include <utils/rel.h>
#include <utils/typcache.h>
#include <utils/varlena.h>

#pragma GCC diagnostic pop

#if PG_VERSION_NUM < 170000
#  error "supatype_mask requires PostgreSQL 17 or later"
#endif

/// The security label provider name. Labels are written as
///
///   SECURITY LABEL FOR supatype ON COLUMN public.posts.salary
///     IS 'MASK READ public.can_read_posts__salary WRITE public.can_write_posts__salary';
///
/// `pg_dump` carries security labels automatically, so a masked column stays masked
/// across a dump/restore without the engine having to re-push.
#define SUPATYPE_MASK_PROVIDER "supatype"

/// One labelled column of one relation, with its predicates already resolved to OIDs.
///
/// Three states, and the difference between the first two matters for cost as well as
/// behaviour:
///
/// * `read_fn` valid: reads are masked per row.
/// * `read_fn` invalid, `force_mask` false: a `WRITE`-only label. Reads are
///   unrestricted, so nothing is rewritten on the read path at all. A rule that only
///   says who may *change* a column should not make every read of it call a predicate
///   that always answers true.
/// * `force_mask`: the fail-closed state. A label that named a predicate which does
///   not exist, has the wrong signature, or is `IMMUTABLE` leaves the column masked
///   unconditionally rather than exposed. Guessing the other way would turn a typo in a
///   label into a silent disclosure.
typedef struct MaskedColumn {
  AttrNumber attnum;
  Oid        coltype;
  int32      coltypmod;
  Oid        colcollation;
  Oid        read_fn;  // InvalidOid when the label restricts writes only
  Oid        write_fn; // InvalidOid when the label restricts reads only
  bool       force_mask;
  // A predicate declared with NO arguments is row-INDEPENDENT: its answer is a
  // function of session state only (role, JWT claims), not of the row. Such a
  // predicate is emitted as an uncorrelated `(SELECT pred())`, which the planner
  // hoists to an InitPlan evaluated ONCE per scan rather than once per row --
  // collapsing the dominant cost of masking a full scan (see mask_rewrite.c).
  // The whole-row overload `pred(t)` is preferred when both exist, so this is
  // opt-in by the predicate's signature and fully backward compatible.
  bool       read_norow;
  bool       write_norow;
} MaskedColumn;

/// Every masked column of one relation. `ncols == 0` is a negative cache entry: the
/// relation was looked at and carries no labels, which is the overwhelmingly common
/// case and must stay cheap.
typedef struct MaskEntry {
  Oid           relid; // hash key
  int           ncols;
  MaskedColumn *cols;
} MaskEntry;

// mask_cache.c
extern void          supatype_mask_cache_init(void);
extern bool          supatype_mask_is_masked(Oid relid);
extern MaskEntry    *supatype_mask_lookup(Oid relid);
extern MaskedColumn *supatype_mask_column(const MaskEntry *entry, AttrNumber attnum);
extern void          supatype_mask_check_label(const ObjectAddress *object,
                                               const char          *seclabel);
extern Oid           supatype_mask_deny_oid(void);

// mask_functions.c

/// What opening a statement's functions showed.
typedef struct MaskExpansion {
  bool  reads_masked;  // it touches a table with masked columns
  bool  reads_by_role; // a function it opened reads a table with row-level security
  List *depends_on;    // PlanInvalItems for functions no longer visible in the tree
} MaskExpansion;

extern void          supatype_mask_functions_init(void);
extern bool          supatype_mask_forbid_inlining(bool forbid);
extern MaskExpansion supatype_mask_expand_functions(Query *query, ParamListInfo params);

// mask_rewrite.c
/// How predicates are written into a query, and what that came to.
typedef struct MaskPredicates {
  bool   inline_companions; // in: read companions into the query (mask_inline.c)
  bool   has_companion;     // out: some predicate has one that may be used
  double budget;            // in: the helper cost past which reading more is pointless
  double helper_cost;       // out: what running the inlined companions' helpers costs
  List  *depends_on;        // out: PlanInvalItems for the functions read into the query
} MaskPredicates;

extern Query *supatype_mask_rewrite(Query *query, MaskPredicates *predicates);
extern Node  *supatype_mask_build_deny(Oid  type, int32 typmod, Oid collation,
                                       const char *message);

// mask_inline.c
extern Node *supatype_mask_inline_predicate(Oid funcid, const Var *row,
                                            MaskPredicates *predicates);

// supatype_mask.c
extern bool supatype_mask_role_is_exempt(void);

#endif /* SUPATYPE_MASK_H */
