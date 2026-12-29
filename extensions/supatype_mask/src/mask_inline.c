/// Reads a predicate as an expression of the query instead of calling it per row.
///
/// A rule that reads another table costs a lookup per row when it runs inside
/// `can_read_<table>__<column>(row)`. Postgres will not inline that function itself: it
/// refuses a body that holds a sub-select. So the schema engine writes a companion beside
/// each such predicate, `_supatype.mask_inline_<hash>(row)`, whose body is one expression
/// over the row with every read of another table in a sub-select that does not depend on the
/// row. Placed in the query, the planner runs that sub-select once and tests each row
/// against the answer.
///
/// The predicate in the label stays the authority. The companion's name carries a hash of
/// the predicate's body, so a predicate edited by hand no longer has a companion and is
/// called, and every check that fails here ends the same way: the caller calls the
/// predicate, which is slower and never wrong. A companion whose body no longer parses, say
/// because a helper was dropped by hand, raises that error, as calling it would.

#include "supatype_mask.h"

#include <access/htup_details.h>
#include <access/relation.h>
#include <access/transam.h>
#include <catalog/pg_language.h>
#include <catalog/pg_namespace.h>
#include <common/cryptohash.h>
#include <common/sha2.h>
#include <executor/functions.h>
#include <nodes/plannodes.h>
#include <optimizer/plancat.h>
#include <parser/analyze.h>
#include <parser/parse_node.h>
#include <storage/lmgr.h>
#include <tcop/tcopprot.h>
#include <utils/array.h>
#include <utils/float.h>
#include <utils/syscache.h>

#define COMPANION_SCHEMA "_supatype"
#define COMPANION_PREFIX "mask_inline_"
#define COMPANION_HASH_BYTES 16
#define IN_RULE_SETTING "supatype.in_rule=on"

/// What a helper costs for each row of the tables it reads, in planner cost units. The
/// planner cannot say: a helper has a SET, so it is planned apart, and shows as a function
/// of a fixed cost. Measured beside the per-row call it saves, which the planner puts at
/// 0.25 and which takes about three times as long.
#define HELPER_ROW_COST 0.08

/// `mask_inline_<first 32 hex digits of the SHA-256 of the predicate's body>`.
static char *
companion_name(const char *body) {
  uint8              digest[PG_SHA256_DIGEST_LENGTH];
  char               hex[COMPANION_HASH_BYTES * 2 + 1];
  pg_cryptohash_ctx *hash = pg_cryptohash_create(PG_SHA256);

  if (pg_cryptohash_init(hash) < 0 ||
      pg_cryptohash_update(hash, (const uint8 *) body, strlen(body)) < 0 ||
      pg_cryptohash_final(hash, digest, sizeof(digest)) < 0)
    elog(ERROR, "supatype_mask: could not hash a predicate: %s",
         pg_cryptohash_error(hash));
  pg_cryptohash_free(hash);

  hex[hex_encode((const char *) digest, COMPANION_HASH_BYTES, hex)] = '\0';

  return psprintf(COMPANION_PREFIX "%s", hex);
}

/// Text of a SQL function's body, or NULL for a function without one: another language, or a
/// SQL-standard body, whose text is empty.
static char *
function_body(HeapTuple proc) {
  if (((Form_pg_proc) GETSTRUCT(proc))->prolang != SQLlanguageId ||
      !heap_attisnull(proc, Anum_pg_proc_prosqlbody, NULL))
    return NULL;

  return TextDatumGetCString(
      SysCacheGetAttrNotNull(PROCOID, proc, Anum_pg_proc_prosrc));
}

/// The settings a function carries, as `name=value` texts.
static int
function_settings(HeapTuple proc, Datum **settings) {
  bool  isnull;
  int   count;
  Datum config = SysCacheGetAttr(PROCOID, proc, Anum_pg_proc_proconfig, &isnull);

  if (isnull) return 0;
  deconstruct_array_builtin(DatumGetArrayTypeP(config), TEXTOID, settings, NULL, &count);
  return count;
}

/// Whether the function carries the engine's mark that a rule is being read.
static bool
is_marked_in_rule(HeapTuple proc) {
  Datum *settings;
  int    count = function_settings(proc, &settings);

  while (count-- > 0)
    if (strcmp(TextDatumGetCString(settings[count]), IN_RULE_SETTING) == 0) return true;

  return false;
}

/// Whether the predicate may be replaced by an expression at all. In the query a SECURITY
/// DEFINER or a SET of its own would be lost, as would the refusal of a caller who may not
/// execute it. The one SET allowed is the engine's mark that a rule is being read, which the
/// companion's helpers have to carry themselves (`drops_rule_mark_walker`).
static bool
predicate_is_replaceable(HeapTuple predicate) {
  Form_pg_proc proc = (Form_pg_proc) GETSTRUCT(predicate);
  Datum       *settings;
  int          count;

  if (proc->prosecdef || proc->pronargs != 1 ||
      object_aclcheck(ProcedureRelationId, proc->oid, GetUserId(), ACL_EXECUTE) !=
          ACLCHECK_OK)
    return false;

  count = function_settings(predicate, &settings);
  return count == 0 || (count == 1 && is_marked_in_rule(predicate));
}

/// Finds a set-returning helper that does not carry the engine's mark. The predicate set it for
/// everything it called, so a helper without it would be answered by the policies a rule stands
/// aside from, and more rows could count. Postgres's own functions read no table.
static bool
drops_rule_mark_walker(Node *node, void *context) {
  if (node == NULL) return false;
  if (IsA(node, Query))
    return query_tree_walker((Query *) node, drops_rule_mark_walker, context, 0);

  if (IsA(node, FuncExpr) && ((FuncExpr *) node)->funcretset &&
      ((FuncExpr *) node)->funcid >= FirstNormalObjectId) {
    HeapTuple proc =
        SearchSysCache1(PROCOID, ObjectIdGetDatum(((FuncExpr *) node)->funcid));
    bool      dropped = !HeapTupleIsValid(proc) || !is_marked_in_rule(proc);

    if (HeapTupleIsValid(proc)) ReleaseSysCache(proc);
    if (dropped) return true;
  }

  return expression_tree_walker(node, drops_rule_mark_walker, context);
}

/// Whether the companion may stand in for the predicate.
///
/// The same owner, so that a role able to create a function in the schema cannot plant one.
/// Not SECURITY DEFINER and no SET, because in the query neither would take effect.
static bool
companion_is_usable(HeapTuple companion, HeapTuple predicate) {
  Form_pg_proc proc = (Form_pg_proc) GETSTRUCT(companion);

  return proc->prolang == SQLlanguageId && proc->prokind == PROKIND_FUNCTION &&
         proc->provolatile == PROVOLATILE_STABLE && !proc->prosecdef &&
         !proc->proretset && proc->prorettype == BOOLOID &&
         proc->proowner == ((Form_pg_proc) GETSTRUCT(predicate))->proowner &&
         heap_attisnull(companion, Anum_pg_proc_proconfig, NULL) &&
         object_aclcheck(ProcedureRelationId, proc->oid, GetUserId(), ACL_EXECUTE) ==
             ACLCHECK_OK;
}

/// The catalog row of a companion that may be used, or NULL. Looked up without
/// `LookupFuncName`, which raises for a caller who may not use the schema.
static HeapTuple
find_companion(HeapTuple predicate) {
  Form_pg_proc proc = (Form_pg_proc) GETSTRUCT(predicate);
  Oid          schema = get_namespace_oid(COMPANION_SCHEMA, true);
  char        *body   = function_body(predicate);
  HeapTuple    companion;

  if (!OidIsValid(schema) || body == NULL || !predicate_is_replaceable(predicate) ||
      object_aclcheck(NamespaceRelationId, schema, GetUserId(), ACL_USAGE) !=
          ACLCHECK_OK)
    return NULL;

  companion = SearchSysCache3(PROCNAMEARGSNSP, PointerGetDatum(companion_name(body)),
                              PointerGetDatum(&proc->proargtypes),
                              ObjectIdGetDatum(schema));

  if (!HeapTupleIsValid(companion)) return NULL;
  if (companion_is_usable(companion, predicate)) return companion;

  ReleaseSysCache(companion);
  return NULL;
}

/// A relation read by a sub-select. The rewriter has already run, so row-level security
/// would not be added to it, and neither would a mask.
static bool
reads_relation_walker(Node *node, void *context) {
  if (node == NULL) return false;

  if (IsA(node, Query)) {
    Query    *query = (Query *) node;
    ListCell *lc;

    foreach (lc, query->rtable)
      if (lfirst_node(RangeTblEntry, lc)->rtekind == RTE_RELATION) return true;

    return query_tree_walker(query, reads_relation_walker, context, 0);
  }

  return expression_tree_walker(node, reads_relation_walker, context);
}

/// The one expression of `SELECT <expression>`, or NULL for any other statement.
static Node *
sole_expression(Query *query) {
  Node *expr;

  if (query->commandType != CMD_SELECT || query->utilityStmt != NULL ||
      query->hasAggs || query->hasWindowFuncs || query->hasTargetSRFs ||
      query->cteList != NIL || query->rtable != NIL ||
      query->jointree->fromlist != NIL || query->jointree->quals != NULL ||
      query->groupClause != NIL || query->groupingSets != NIL ||
      query->havingQual != NULL || query->sortClause != NIL ||
      query->distinctClause != NIL || query->limitOffset != NULL ||
      query->limitCount != NULL || query->setOperations != NULL ||
      list_length(query->targetList) != 1)
    return NULL;

  expr = (Node *) linitial_node(TargetEntry, query->targetList)->expr;

  if (exprType(expr) != BOOLOID || reads_relation_walker(expr, NULL) ||
      contain_volatile_functions(expr))
    return NULL;

  return expr;
}

/// The companion's body as an expression over its parameter, or NULL.
static Node *
parse_companion(HeapTuple companion) {
  char       *body = function_body(companion);
  List       *statements;
  ParseState *pstate;
  Query      *query;

  if (body == NULL) return NULL;

  statements = pg_parse_query(body);
  if (list_length(statements) != 1) return NULL;

  pstate               = make_parsestate(NULL);
  pstate->p_sourcetext = body;
  sql_fn_parser_setup(pstate, prepare_sql_fn_parse_info(companion, NULL, InvalidOid));
  query = transformTopLevelStmt(pstate, linitial_node(RawStmt, statements));
  free_parsestate(pstate);

  return sole_expression(query);
}

typedef struct RowForParam {
  const Var *row;
  Index      depth; // sub-selects entered since the top of the expression
} RowForParam;

/// Puts the row reference where the companion names its parameter.
static Node *
row_for_param_mutator(Node *node, void *context) {
  RowForParam *ctx = (RowForParam *) context;

  if (node == NULL) return NULL;

  if (IsA(node, Param) && ((Param *) node)->paramkind == PARAM_EXTERN) {
    Var *row = (Var *) copyObject(ctx->row);

    row->varlevelsup += ctx->depth;
    return (Node *) row;
  }

  if (IsA(node, Query)) {
    Query *query;

    ctx->depth++;
    query = query_tree_mutator((Query *) node, row_for_param_mutator, context, 0);
    ctx->depth--;
    return (Node *) query;
  }

  return expression_tree_mutator(node, row_for_param_mutator, context);
}

/// How many rows the named table holds, or infinity when nothing says: it is not a plain table
/// or a materialized view, or it cannot be looked at here and now.
///
/// Asked as the planner asks, from the size of the table's file and how full its pages were
/// when last counted. The count in the catalog alone would not do: autovacuum counts a table
/// only after some 50 changes, so a small lookup table may never have one.
///
/// Only a price depends on this, so nothing here may fail or hold up the statement: not a
/// schema the caller may not use, which a helper of its owner's rights may read, and not a
/// migration holding the table.
static double
table_rows(const RangeVar *name) {
  double      rows = get_float8_infinity();
  double      visible;
  BlockNumber pages;
  Relation    rel;
  Oid         relid;

  if (name->schemaname != NULL) {
    Oid schema = get_namespace_oid(name->schemaname, true);

    if (!OidIsValid(schema) || object_aclcheck(NamespaceRelationId, schema, GetUserId(),
                                               ACL_USAGE) != ACLCHECK_OK)
      return rows;
  }

  relid = RangeVarGetRelid(name, NoLock, true);
  if (!OidIsValid(relid) || !ConditionalLockRelationOid(relid, AccessShareLock)) return rows;

  rel = try_relation_open(relid, NoLock);
  if (rel != NULL) {
    if (RELKIND_HAS_TABLE_AM(rel->rd_rel->relkind))
      estimate_rel_size(rel, NULL, &pages, &rows, &visible);
    relation_close(rel, NoLock);
  }
  UnlockRelationOid(relid, AccessShareLock);

  return rows;
}

/// Adds up the rows of the tables a helper's body names.
static bool
table_rows_walker(Node *node, void *context) {
  if (node == NULL) return false;

  if (IsA(node, RangeVar)) {
    *(double *) context += table_rows((RangeVar *) node);
    return false;
  }

  return raw_expression_tree_walker(node, table_rows_walker, context);
}

/// The rows of every table a helper reads, or infinity for one whose body cannot be read.
static double
helper_rows(Oid funcid) {
  HeapTuple proc = SearchSysCache1(PROCOID, ObjectIdGetDatum(funcid));
  char     *body = HeapTupleIsValid(proc) ? function_body(proc) : NULL;
  double    rows = body == NULL ? get_float8_infinity() : 0;
  ListCell *lc;

  if (HeapTupleIsValid(proc)) ReleaseSysCache(proc);
  if (body != NULL)
    foreach (lc, pg_parse_query(body))
      table_rows_walker(lfirst_node(RawStmt, lc)->stmt, &rows);

  return rows;
}

/// Adds the cost of every set-returning helper the expression runs. Each reference to a
/// masked column runs its own.
static bool
helper_cost_walker(Node *node, void *context) {
  if (node == NULL) return false;
  if (IsA(node, Query))
    return query_tree_walker((Query *) node, helper_cost_walker, context, 0);

  if (IsA(node, FuncExpr) && ((FuncExpr *) node)->funcretset)
    *(double *) context += helper_rows(((FuncExpr *) node)->funcid) * HELPER_ROW_COST;

  return expression_tree_walker(node, helper_cost_walker, context);
}

/// Makes a cached plan stale when a function whose body it was built from changes, as the
/// planner does for a function it inlines itself. Without it a session that prepared the
/// query would go on applying the old rule.
static void
depend_on_function(MaskPredicates *predicates, Oid funcid) {
  PlanInvalItem *item = makeNode(PlanInvalItem);

  item->cacheId          = PROCOID;
  item->hashValue        = GetSysCacheHashValue1(PROCOID, ObjectIdGetDatum(funcid));
  predicates->depends_on = lappend(predicates->depends_on, item);
}

/// The predicate `funcid` over the row `row` as an expression, or NULL when it has to be
/// called. When companions are not asked for, only notes that there is one. Once the helpers
/// cost more than the companions could save, the plan is lost and no more are read.
Node *
supatype_mask_inline_predicate(Oid funcid, const Var *row, MaskPredicates *predicates) {
  HeapTuple   predicate;
  HeapTuple   companion;
  Node       *expr = NULL;
  RowForParam ctx  = {row, 0};

  if (predicates->inline_companions ? predicates->helper_cost >= predicates->budget
                                    : predicates->has_companion)
    return NULL;

  predicate = SearchSysCache1(PROCOID, ObjectIdGetDatum(funcid));
  if (!HeapTupleIsValid(predicate)) return NULL;
  companion = find_companion(predicate);
  if (companion == NULL) {
    ReleaseSysCache(predicate);
    return NULL;
  }

  predicates->has_companion = true;
  if (predicates->inline_companions) expr = parse_companion(companion);
  if (expr != NULL && is_marked_in_rule(predicate) && drops_rule_mark_walker(expr, NULL))
    expr = NULL;
  ReleaseSysCache(predicate);
  if (expr != NULL) {
    depend_on_function(predicates, funcid);
    depend_on_function(predicates, ((Form_pg_proc) GETSTRUCT(companion))->oid);
    helper_cost_walker(expr, &predicates->helper_cost);
  }
  ReleaseSysCache(companion);

  return expr == NULL ? NULL : row_for_param_mutator(expr, &ctx);
}
