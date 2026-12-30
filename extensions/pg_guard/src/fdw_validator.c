#include "fdw_validator.h"

#include <catalog/pg_language_d.h>
#include <catalog/pg_type_d.h>
#include <foreign/foreign.h>
#include <parser/parse_func.h>
#include <utils/lsyscache.h>

// Whether `function` is a C function, and the one with this symbol unless
// `symbol` is NULL.
static bool is_c_function(Oid function, const char *symbol) {
  if (!OidIsValid(function)) {
    return false;
  }

  HeapTuple tuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(function));
  if (!HeapTupleIsValid(tuple)) {
    elog(ERROR, "cache lookup failed for function %u", function);
  }

  Form_pg_proc proc   = (Form_pg_proc)GETSTRUCT(tuple);
  bool         isnull = false;
  Datum        source =
      SysCacheGetAttr(PROCOID, tuple, Anum_pg_proc_prosrc, &isnull);
  bool matches = proc->prolang == ClanguageId &&
                 (symbol == NULL ||
                  (!isnull && strcmp(TextDatumGetCString(source), symbol) == 0));

  ReleaseSysCache(tuple);
  return matches;
}

// The validator that the statement names, or InvalidOid when it names none.
static Oid validator_of(List *func_options) {
  const Oid argtypes[] = {TEXTARRAYOID, OIDOID};
  ListCell *cell       = NULL;

  foreach (cell, func_options) {
    DefElem *defel = (DefElem *)lfirst(cell);

    if (strcmp(defel->defname, "validator") == 0 && defel->arg != NULL) {
      return LookupFuncName((List *)defel->arg, lengthof(argtypes), argtypes,
                            false);
    }
  }
  return InvalidOid;
}

// PostgreSQL calls the validator while it creates the wrapper, so it has to be
// one that a superuser installed, as every C function is.
void require_c_validator(List *func_options) {
  Oid validator = validator_of(func_options);

  if (!OidIsValid(validator) || is_c_function(validator, NULL)) {
    return;
  }

  ereport(ERROR,
          (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
           errmsg("the validator of a foreign-data wrapper must be a C "
                  "function"),
           errdetail("The function \"%s\" is not.", get_func_name(validator))));
}

// postgres_fdw's validator is what checks the options of its servers and user
// mappings, so its handler goes with it.
void require_postgres_fdw_validator(const char *fdwname) {
  ForeignDataWrapper *fdw = GetForeignDataWrapperByName(fdwname, false);

  if (!is_c_function(fdw->fdwhandler, "postgres_fdw_handler") ||
      is_c_function(fdw->fdwvalidator, "postgres_fdw_validator")) {
    return;
  }

  ereport(ERROR,
          (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
           errmsg("foreign-data wrapper \"%s\" must use the validator "
                  "postgres_fdw_validator",
                  fdwname),
           errdetail("It uses the handler postgres_fdw_handler.")));
}
