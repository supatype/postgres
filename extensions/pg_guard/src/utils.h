#ifndef UTILS_H
#define UTILS_H

#include <postgres.h>

#include <catalog/pg_authid.h>
#include <commands/user.h>
#include <miscadmin.h>
#include <nodes/params.h>
#include <tcop/dest.h>
#include <tcop/utility.h>
#include <utils/acl.h>
#include <utils/queryenvironment.h>

// helper for testing a guc config
#if TEST
#  define PG_GUARD_GUC_CONTEXT_SIGHUP PGC_USERSET
#else
#  define PG_GUARD_GUC_CONTEXT_SIGHUP PGC_SIGHUP
#endif

/**
 * Switch to a superuser and save the original role. Caller is responsible for
 * calling switch_to_original_role() afterwards.
 */
extern void switch_to_superuser(const char *superuser, bool *already_switched);

/**
 * Restore the saved original role. Caller is responsible for ensuring
 * switch_to_superuser() was called.
 */
extern void switch_to_original_role(void);

/**
 * Returns `false` if either s1 or s2 is NULL.
 */
extern bool is_string_in_comma_delimited_string(const char *s1, const char *s2);

extern bool remove_ending_wildcard(char *);

/**
 * A safe search_path built from the caller's own: its schemas are kept, in
 * order, so a script still creates objects where it did; any explicit
 * pg_catalog is dropped so pg_catalog is searched implicitly, which puts it
 * ahead of every caller schema; and pg_temp is moved to the end. A script run
 * under it resolves an unqualified built-in name from the real catalog, and no
 * temporary object can shadow one. palloc'd in the current memory context.
 */
extern char *pg_guard_fixed_search_path(void);

typedef enum { ALT_FDW, ALT_PUB, ALT_EVTRIG } altered_obj_type;

extern void alter_owner(const char *obj_name, Oid role_oid,
                        altered_obj_type obj_type);

#endif
