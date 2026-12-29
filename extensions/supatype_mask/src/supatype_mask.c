/// supatype_mask -- per-column read masking and write rejection, driven by security
/// labels and enforced in the planner.
///
/// Loaded through `shared_preload_libraries` and not `session_preload_libraries`, which is
/// PGC_SUSET and would let a superuser narrow the preload for the data-plane role alone.
/// The library registers the `supatype` label provider and two hooks; the SQL extension
/// supplies only the rejection function. A database can therefore have the library without
/// the extension (masking works, a rejection raises "supatype_mask.deny() is not
/// available") but not the reverse.

#include "supatype_mask.h"

#include <nodes/plannodes.h>

PG_MODULE_MAGIC;

void _PG_init(void);

static planner_hook_type      prev_planner_hook      = NULL;
static ProcessUtility_hook_type prev_process_utility = NULL;

static char *exempt_roles = NULL;
static bool  mask_enabled = true;

/// Who sees through the mask.
///
/// An explicit role list plus superusers, and nothing else. In particular never "is
/// the table owner": ownership is incidental to whether a caller should read a masked
/// column, and PostgREST connecting as the owner is exactly the case that would make
/// the whole mechanism a no-op.
bool
supatype_mask_role_is_exempt(void) {
  Oid       roleid;
  char     *rawstring;
  List     *names = NIL;
  ListCell *lc;
  bool      exempt = false;

  if (!mask_enabled) return true;

  roleid = GetUserId();
  if (superuser_arg(roleid)) return true;

  if (exempt_roles == NULL || exempt_roles[0] == '\0') return false;

  rawstring = pstrdup(exempt_roles);
  if (!SplitIdentifierString(rawstring, ',', &names)) {
    // An unparseable list exempts nobody, which is the safe reading.
    pfree(rawstring);
    return false;
  }

  foreach (lc, names) {
    Oid candidate = get_role_oid((char *) lfirst(lc), true);

    if (OidIsValid(candidate) && candidate == roleid) {
      exempt = true;
      break;
    }
  }

  list_free(names);
  pfree(rawstring);

  return exempt;
}

static PlannedStmt *
plan_next(Query *parse, const char *query_string, int cursorOptions,
          ParamListInfo boundParams) {
  if (prev_planner_hook != NULL)
    return prev_planner_hook(parse, query_string, cursorOptions, boundParams);

  return standard_planner(parse, query_string, cursorOptions, boundParams);
}

/// Below this planner cost a statement calls its predicates without a second look: it is
/// over in about the time another round of planning takes.
#define CHEAP_STATEMENT_COST 100.0

/// Plans a statement with its columns masked, calling each predicate per row or reading its
/// companion once per statement, whichever is estimated to cost less.
///
/// Calls win for a page of rows and companions for a scan, and only the planner knows which
/// a statement is. So the calls are planned first, and the companions only for a statement
/// dear enough to pay for the helpers they run.
static PlannedStmt *
plan_masked(Query *parse, const char *query_string, int cursorOptions,
            ParamListInfo boundParams) {
  Query         *original = (Query *) copyObject(parse); // both passes edit in place
  MaskPredicates called   = {0};
  MaskPredicates inlined  = {.inline_companions = true};
  PlannedStmt   *by_call;
  PlannedStmt   *by_companion;
  double         budget;

  parse   = supatype_mask_rewrite(parse, &called);
  by_call = plan_next(parse, query_string, cursorOptions, boundParams);
  budget  = by_call->planTree->total_cost;
  if (!called.has_companion || budget <= CHEAP_STATEMENT_COST) return by_call;

  inlined.budget = budget - CHEAP_STATEMENT_COST;
  original       = supatype_mask_rewrite(original, &inlined);
  if (inlined.helper_cost >= inlined.budget) return by_call;

  by_companion = plan_next(original, query_string, cursorOptions, boundParams);
  if (by_companion->planTree->total_cost + inlined.helper_cost >= budget) return by_call;

  by_companion->invalItems = list_concat(by_companion->invalItems, inlined.depends_on);
  return by_companion;
}

static PlannedStmt *
plan_statement(Query *parse, const char *query_string, int cursorOptions,
               ParamListInfo boundParams) {
  PlannedStmt  *stmt;
  MaskExpansion expanded = {0};

  if (mask_enabled) expanded = supatype_mask_expand_functions(parse, boundParams);

  // From here on a function put in place of its call would never be masked.
  supatype_mask_forbid_inlining(mask_enabled);
  if (expanded.reads_masked && !supatype_mask_role_is_exempt())
    stmt = plan_masked(parse, query_string, cursorOptions, boundParams);
  else
    stmt = plan_next(parse, query_string, cursorOptions, boundParams);

  // Whether the columns are masked was decided by the role planning the statement, so a
  // cached plan must not serve another role. Set for an exempt role above all: its plan
  // is the one with no mask in it. The planner does the same for row-level security, and
  // no longer sees that of a function opened here.
  if (expanded.reads_masked || expanded.reads_by_role) stmt->dependsOnRole = true;
  stmt->invalItems = list_concat(stmt->invalItems, expanded.depends_on);

  return stmt;
}

/// Planning can run a function, which plans statements of its own, so each statement sets
/// whether inlining is allowed and puts back what it found.
static PlannedStmt *
supatype_mask_planner(Query *parse, const char *query_string, int cursorOptions,
                      ParamListInfo boundParams) {
  PlannedStmt *volatile stmt;
  bool         outer = supatype_mask_forbid_inlining(false);

  PG_TRY();
  {
    stmt = plan_statement(parse, query_string, cursorOptions, boundParams);
  }
  PG_FINALLY();
  {
    supatype_mask_forbid_inlining(outer);
  }
  PG_END_TRY();

  return stmt;
}

/// `COPY <table> TO` builds no target list the way a `SELECT` does, so it never reaches
/// the planner and would stream the unmasked column straight out. Rewriting it into
/// `COPY (SELECT <columns> FROM <table>) TO` sends it through the planner, where the
/// same masking applies.
static bool
copy_relation_is_masked(CopyStmt *stmt) {
  Oid relid = RangeVarGetRelid(stmt->relation, AccessShareLock, false);

  return supatype_mask_is_masked(relid);
}

static void
rewrite_copy_to(CopyStmt *stmt) {
  Oid         relid;
  Relation    rel;
  TupleDesc   desc;
  SelectStmt *select;
  List       *targets = NIL;
  RangeVar   *source  = copyObject(stmt->relation);
  ListCell   *lc;

  relid = RangeVarGetRelid(source, AccessShareLock, false);

  // COPY of a table leaves out the rows of the tables that inherit from it.
  if (get_rel_relkind(relid) == RELKIND_RELATION) source->inh = false;

  if (stmt->attlist != NIL) {
    foreach (lc, stmt->attlist) {
      char      *colname = strVal(lfirst(lc));
      ResTarget *target  = makeNode(ResTarget);
      ColumnRef *ref     = makeNode(ColumnRef);

      ref->fields   = list_make1(makeString(colname));
      ref->location = -1;
      target->name  = colname;
      target->val   = (Node *) ref;
      target->location = -1;
      targets       = lappend(targets, target);
    }
  } else {
    int attno;

    rel  = relation_open(relid, AccessShareLock);
    desc = RelationGetDescr(rel);

    for (attno = 1; attno <= desc->natts; attno++) {
      Form_pg_attribute att = TupleDescAttr(desc, attno - 1);
      ResTarget        *target;
      ColumnRef        *ref;

      if (att->attisdropped) continue;

      ref           = makeNode(ColumnRef);
      ref->fields   = list_make1(makeString(pstrdup(NameStr(att->attname))));
      ref->location = -1;

      target           = makeNode(ResTarget);
      target->name     = pstrdup(NameStr(att->attname));
      target->val      = (Node *) ref;
      target->location = -1;
      targets          = lappend(targets, target);
    }

    relation_close(rel, AccessShareLock);
  }

  select             = makeNode(SelectStmt);
  select->targetList = targets;
  select->fromClause = list_make1(source);

  stmt->query    = (Node *) select;
  stmt->relation = NULL;
  stmt->attlist  = NIL;
}

/// `COPY <table> FROM` goes straight to the table's insert path, so no assignment
/// coercion can reach it. Refusing is the only fail-closed answer.
static void
refuse_copy_from(void) {
  ereport(ERROR,
          errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
          errmsg("COPY FROM is not supported on a table with masked columns"),
          errdetail("COPY FROM bypasses the per-column write checks."),
          errhint("Use INSERT, or run as an exempt role."));
}

/// Updating `pg_seclabel` touches no catalog anything caches, so it emits no
/// invalidation of its own and this backend's resolved predicates would stay stale
/// until the next unrelated DDL. Issuing the invalidation ourselves is what makes a
/// label change take effect -- and it has to broadcast, because the push that writes
/// the label is not the session that will read it.
static void
invalidate_after_seclabel(SecLabelStmt *stmt) {
  ObjectAddress address;
  Relation      rel = NULL;

  if (stmt->provider == NULL ||
      pg_strcasecmp(stmt->provider, SUPATYPE_MASK_PROVIDER) != 0)
    return;

  if (stmt->objtype != OBJECT_COLUMN) return;

  address = get_object_address(stmt->objtype, stmt->object, &rel, AccessShareLock,
                              true);
  if (rel != NULL) relation_close(rel, NoLock);

  if (address.classId == RelationRelationId && OidIsValid(address.objectId))
    CacheInvalidateRelcacheByRelid(address.objectId);
}

static void
supatype_mask_utility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree,
                      ProcessUtilityContext context, ParamListInfo params,
                      QueryEnvironment *queryEnv, DestReceiver *dest,
                      QueryCompletion *qc) {
  Node *stmt = pstmt->utilityStmt;

  if (IsA(stmt, CopyStmt) && IsTransactionState() &&
      !supatype_mask_role_is_exempt()) {
    CopyStmt *copystmt = (CopyStmt *) stmt;

    // `COPY (query)` already goes through the planner.
    if (copystmt->relation != NULL && copy_relation_is_masked(copystmt)) {
      if (copystmt->is_from) refuse_copy_from();

      if (readOnlyTree) {
        // The caller owns this tree -- copy before editing.
        pstmt        = copyObject(pstmt);
        copystmt     = (CopyStmt *) pstmt->utilityStmt;
        readOnlyTree = false;
      }

      rewrite_copy_to(copystmt);
    }
  }

  if (prev_process_utility != NULL)
    prev_process_utility(pstmt, queryString, readOnlyTree, context, params, queryEnv,
                         dest, qc);
  else
    standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params,
                            queryEnv, dest, qc);

  if (IsA(stmt, SecLabelStmt)) invalidate_after_seclabel((SecLabelStmt *) stmt);
}

/// The rejection function the rewrite plants in a `CASE` branch.
///
/// `VOLATILE` and not strict, deliberately. Immutable with constant arguments would be
/// folded at plan time, so the error would fire before the `CASE` could short-circuit
/// and every statement touching the column would fail.
PG_FUNCTION_INFO_V1(supatype_mask_deny);

Datum
supatype_mask_deny(PG_FUNCTION_ARGS) {
  const char *message = "permission denied for a masked column";

  if (!PG_ARGISNULL(0)) message = text_to_cstring(PG_GETARG_TEXT_PP(0));

  ereport(ERROR, errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("%s", message));

  PG_RETURN_NULL();
}

/// A plan already cached was built under the old value of a setting that decides who sees
/// through the mask.
static void
forget_plans_on_exempt_roles(const char *newval, void *extra) {
  (void) newval;
  (void) extra;
  ResetPlanCache();
}

static void
forget_plans_on_enabled(bool newval, void *extra) {
  (void) newval;
  (void) extra;
  ResetPlanCache();
}

void
_PG_init(void) {
  supatype_mask_cache_init();
  supatype_mask_functions_init();

  register_label_provider(SUPATYPE_MASK_PROVIDER, supatype_mask_check_label);

  prev_planner_hook = planner_hook;
  planner_hook      = supatype_mask_planner;

  prev_process_utility = ProcessUtility_hook;
  ProcessUtility_hook  = supatype_mask_utility;

  DefineCustomStringVariable(
      "supatype_mask.exempt_roles",
      "Comma-separated roles that read masked columns unmasked", NULL,
      &exempt_roles, "service_role", PGC_SIGHUP, 0, NULL, forget_plans_on_exempt_roles, NULL);

  // PGC_SIGHUP, not PGC_SUSET, and for the same reason pg_guard makes every one of its
  // own settings SIGHUP: a security control must not be reachable from SQL.
  //
  // As PGC_SUSET this was a one-statement, permanent, invisible bypass --
  // `ALTER ROLE authenticated SET supatype_mask.enabled = off` unmasks every column for
  // the entire data plane, survives reconnects and restarts, and leaves nothing in the
  // schema. That matters more than "a superuser can do anything" suggests, because the
  // other ways to disable masking are all drift-detectable: dropping a label or the
  // extension is a schema change the differ reports on the next push. A GUC is not.
  //
  // Break-glass is now an edit to postgresql.conf plus a reload -- deliberate, on disk,
  // and reviewable.
  DefineCustomBoolVariable(
      "supatype_mask.enabled", "Whether column masking is applied", NULL,
      &mask_enabled, true, PGC_SIGHUP, 0, NULL, forget_plans_on_enabled, NULL);

  MarkGUCPrefixReserved("supatype_mask");

  // An operator should learn that masking is off from the log, not by noticing that data
  // which should have been masked was not. LOG rather than WARNING so it reaches the
  // server log without being delivered to every connecting client.
  if (!mask_enabled)
    ereport(LOG,
            errmsg("supatype_mask: column masking is disabled by "
                   "supatype_mask.enabled = off"),
            errdetail("Labelled columns are returned unmasked to every caller."));
}
