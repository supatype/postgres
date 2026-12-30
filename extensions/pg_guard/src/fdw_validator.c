#include "fdw_validator.h"

#include <catalog/pg_language_d.h>
#include <foreign/foreign.h>

// Whether `function` is the C function with this symbol. Only a superuser can
// create or replace a C function, so the answer cannot be changed later by the
// role that owns the wrapper.
static bool is_c_symbol(Oid function, const char *symbol) {
  if (!OidIsValid(function)) {
    return false;
  }

  HeapTuple tuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(function));
  if (!HeapTupleIsValid(tuple)) {
    elog(ERROR, "cache lookup failed for function %u", function);
  }

  Form_pg_proc proc  = (Form_pg_proc)GETSTRUCT(tuple);
  bool         isnull = false;
  Datum        source =
      SysCacheGetAttr(PROCOID, tuple, Anum_pg_proc_prosrc, &isnull);
  bool matches = proc->prolang == ClanguageId && !isnull &&
                 strcmp(TextDatumGetCString(source), symbol) == 0;

  ReleaseSysCache(tuple);
  return matches;
}

// postgres_fdw's validator is what keeps password_required to superusers, so a
// wrapper without it would let any user mapping switch that check off.
void require_postgres_fdw_validator(const char *fdwname) {
  ForeignDataWrapper *fdw = GetForeignDataWrapperByName(fdwname, false);

  if (!is_c_symbol(fdw->fdwhandler, "postgres_fdw_handler") ||
      is_c_symbol(fdw->fdwvalidator, "postgres_fdw_validator")) {
    return;
  }

  ereport(ERROR,
          (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
           errmsg("foreign-data wrapper \"%s\" must use the validator "
                  "postgres_fdw_validator",
                  fdwname),
           errdetail("It uses the handler postgres_fdw_handler.")));
}
