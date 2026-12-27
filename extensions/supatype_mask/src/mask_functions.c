/// Finding the masked tables a query reads, including through functions.
///
/// `SELECT * FROM rpc()` names no table, but when `rpc` is a simple SQL function the
/// planner replaces the call with the function's own query. It does that after the planner
/// hook has run, so the tables that query reads would never have been rewritten and their
/// masked columns would come back in full. So the replacement is made here first, with the
/// planner's own function and in the way `preprocess_function_rtes` makes it, so whatever
/// the planner would have added is in the tree before it is masked.
///
/// A call left alone here runs as a statement of its own, which comes through the hook
/// itself, as the role the function runs as. The planner must then leave it alone too, and
/// would not always: an argument refused here can fold to a constant once subqueries are
/// pulled up. `supatype_mask_forbid_inlining` is what stops it.

#include "supatype_mask.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#pragma GCC diagnostic ignored "-Wsign-compare"
#include <nodes/pathnodes.h>
#include <optimizer/clauses.h>
#pragma GCC diagnostic pop

/// `root` stands in for the planner's own, which does not exist yet, and is made at the
/// first function met. The functions called here use it to read the statement's parameters
/// and to record which functions the plan now depends on.
typedef struct ExpandCtx {
  ParamListInfo params;
  PlannerInfo  *root;
  List         *open; // the functions whose bodies the walk is inside
  bool          reads_masked;
} ExpandCtx;

static PlannerInfo *
stand_in_root(ExpandCtx *ctx, Query *query) {
  if (ctx->root == NULL) {
    ctx->root                    = makeNode(PlannerInfo);
    ctx->root->glob              = makeNode(PlannerGlobal);
    ctx->root->glob->boundParams = ctx->params;
    ctx->root->query_level       = 1;
    ctx->root->planner_cxt       = CurrentMemoryContext;
  }
  ctx->root->parse = query;

  return ctx->root;
}

/// The function a FROM entry calls, or InvalidOid when it is not one plain call.
static Oid
called_function(const RangeTblEntry *rte) {
  Node *call;

  if (list_length(rte->functions) != 1) return InvalidOid;
  call = linitial_node(RangeTblFunction, rte->functions)->funcexpr;

  return IsA(call, FuncExpr) ? ((FuncExpr *) call)->funcid : InvalidOid;
}

/// Replaces the call with the function's query and returns the function, or returns
/// InvalidOid and leaves the call.
///
/// A function is not opened again inside its own body. One that calls itself may stop only
/// in a branch the planner folds away, which this walk does not see.
static Oid
expand_function(ExpandCtx *ctx, PlannerInfo *root, RangeTblEntry *rte) {
  Oid    funcid;
  Query *body;

  rte->functions = (List *) eval_const_expressions(root, (Node *) rte->functions);
  funcid         = called_function(rte);
  if (!OidIsValid(funcid) || list_member_oid(ctx->open, funcid)) return InvalidOid;

  body = inline_set_returning_function(root, rte);
  if (body == NULL) return InvalidOid;

  // `functions` stays set, as the planner leaves it, for whole-row references.
  rte->rtekind          = RTE_SUBQUERY;
  rte->subquery         = body;
  rte->security_barrier = false;
  rte->funcordinality   = false;

  return funcid;
}

static bool
expand_walker(Node *node, void *context) {
  ExpandCtx *ctx = (ExpandCtx *) context;
  Query     *query;
  ListCell  *lc;

  if (node == NULL) return false;
  if (!IsA(node, Query)) return expression_tree_walker(node, expand_walker, context);

  query = (Query *) node;
  foreach (lc, query->rtable) {
    RangeTblEntry *rte    = lfirst_node(RangeTblEntry, lc);
    Oid            opened = InvalidOid;

    if (rte->rtekind == RTE_FUNCTION)
      opened = expand_function(ctx, stand_in_root(ctx, query), rte);
    else if (rte->rtekind == RTE_RELATION && supatype_mask_is_masked(rte->relid))
      ctx->reads_masked = true;

    // Into the query just put in place, so a function that calls another is followed down.
    if (OidIsValid(opened)) ctx->open = lappend_oid(ctx->open, opened);
    range_table_entry_walker(rte, expand_walker, context, 0);
    if (OidIsValid(opened)) ctx->open = list_delete_last(ctx->open);
  }

  return query_tree_walker(query, expand_walker, context, QTW_IGNORE_RANGE_TABLE);
}

/// Puts the body of every function the planner would inline into `query`, and returns what
/// the plan has to know about it.
///
/// Runs on every statement, so it allocates nothing when there is no function to expand.
MaskExpansion
supatype_mask_expand_functions(Query *query, ParamListInfo params) {
  ExpandCtx     ctx      = {.params = params};
  MaskExpansion expanded = {0};

  expand_walker((Node *) query, &ctx);

  expanded.reads_masked = ctx.reads_masked;
  if (ctx.root != NULL) {
    expanded.reads_by_role = ctx.root->glob->dependsOnRole;
    expanded.depends_on    = ctx.root->glob->invalItems;
  }

  return expanded;
}

static bool                 inlining_forbidden   = false;
static needs_fmgr_hook_type prev_needs_fmgr_hook = NULL;

/// The planner does not inline a function that a plugin wants to see called, so claiming
/// the set-returning ones keeps their calls in place. Nothing is hooked: the claim is only
/// made while a statement is planned.
static bool
claims_function(Oid funcid) {
  if (prev_needs_fmgr_hook != NULL && prev_needs_fmgr_hook(funcid)) return true;

  return inlining_forbidden && get_func_retset(funcid);
}

void
supatype_mask_functions_init(void) {
  prev_needs_fmgr_hook = needs_fmgr_hook;
  needs_fmgr_hook      = claims_function;
}

/// Forbids or allows inlining of functions in FROM, and returns the setting it replaces.
bool
supatype_mask_forbid_inlining(bool forbid) {
  bool previous = inlining_forbidden;

  inlining_forbidden = forbid;

  return previous;
}
