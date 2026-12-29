#include "extension_custom_scripts.h"

#include "utils.h"

// Prevent recursively running custom scripts
static bool running_custom_script = false;

// This produces a char surrounded by a triple single quote like '''x'''
// This is so when it gets interpreted by SQL it converts to a single quote
// surround: 'x' To see an example, do `select 'x';` vs `select '''x''';` on
// psql.
static char *sql_literal(const char *str) {
  return str == NULL ? "'null'" : // also handle the NULL cstr case
             quote_literal_cstr(quote_literal_cstr(str));
}

static void run_custom_script(const char *filename, const char *extname,
                              const char *extschema, const char *extversion,
                              bool extcascade) {
  if (running_custom_script) {
    return;
  }
  running_custom_script = true;

  static const char sql_replace_template[] = "\
    do $_$\
    begin\
      execute replace(replace(replace(replace(\
            pg_read_file(%s)\
          , '@extname@', %s)\
          , '@extschema@', %s)\
          , '@extversion@', %s)\
          , '@extcascade@', %s);\
    exception\
      when undefined_file then\
        null;\
    end; $_$";

  static const size_t max_sql_len =
      sizeof(sql_replace_template) + MAXPGPATH // max size of a file path
      + 3 * (NAMEDATALEN + 6) // 3 *(identifier + 6 single quotes of the SQL
                              // literal, see sql_literal)
      + sizeof("false")       // max size of a bool string value
      ;

  char sql[max_sql_len];

  snprintf(sql, max_sql_len, sql_replace_template, quote_literal_cstr(filename),
           sql_literal(extname), sql_literal(extschema),
           sql_literal(extversion), extcascade ? "'true'" : "'false'");

  PushActiveSnapshot(GetTransactionSnapshot());
  SPI_connect();

  // The script runs as the superuser, so it must not resolve an unqualified
  // name to an object the caller controls. A new GUC nest level pins the search
  // order for the duration of the script and is unwound afterwards, on error
  // too, so the caller's own search_path is restored.
  char *safe_search_path = pg_guard_fixed_search_path();
  int   save_nestlevel   = NewGUCNestLevel();
  set_config_option("search_path", safe_search_path, PGC_USERSET, PGC_S_SESSION,
                    GUC_ACTION_SAVE, true, ERROR, false);

  PG_TRY();
  {
    int rc = SPI_execute(sql, false, 0);
    if (rc != SPI_OK_UTILITY) {
      elog(ERROR, "SPI_execute failed with error code %d", rc);
    }
  }
  PG_CATCH();
  {
    AtEOXact_GUC(false, save_nestlevel);
    running_custom_script = false;
    PG_RE_THROW();
  }
  PG_END_TRY();

  AtEOXact_GUC(true, save_nestlevel);
  SPI_finish();
  PopActiveSnapshot();
  running_custom_script = false;
}

// A per-extension custom script lives in a directory named after the extension,
// so the extension name becomes a path component. Reject a name that could climb
// out of the scripts directory before it is ever placed in a path: a real
// extension name is a bare identifier and never needs a path separator or a
// parent-directory reference.
static void reject_unsafe_extname(const char *extname) {
  if (extname == NULL) {
    return;
  }
  if (strchr(extname, '/') != NULL || strchr(extname, '\\') != NULL ||
      strstr(extname, "..") != NULL) {
    ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                    errmsg("invalid extension name: \"%s\"", extname)));
  }
}

void run_global_before_create_script(
    char *extname, List *options,
    const char *privileged_extensions_custom_scripts_path) {
  DefElem *d_schema = NULL, *d_new_version = NULL, *d_cascade = NULL;
  char    *extschema = NULL, *extversion = NULL;
  bool     extcascade = false;
  char     filename[MAXPGPATH];

  ListCell *option_cell = NULL;

  foreach (option_cell, options) {
    DefElem *defel = (DefElem *)lfirst(option_cell);

    if (strcmp(defel->defname, "schema") == 0) {
      d_schema  = defel;
      extschema = defGetString(d_schema);
    } else if (strcmp(defel->defname, "new_version") == 0) {
      d_new_version = defel;
      extversion    = defGetString(d_new_version);
    } else if (strcmp(defel->defname, "cascade") == 0) {
      d_cascade  = defel;
      extcascade = defGetBoolean(d_cascade);
    }
  }

  snprintf(filename, MAXPGPATH, "%s/before-create.sql",
           privileged_extensions_custom_scripts_path);
  run_custom_script(filename, extname, extschema, extversion, extcascade);
}

void run_ext_before_create_script(
    char *extname, List *options,
    const char *privileged_extensions_custom_scripts_path) {
  DefElem  *d_schema      = NULL;
  DefElem  *d_new_version = NULL;
  DefElem  *d_cascade     = NULL;
  char     *extschema     = NULL;
  char     *extversion    = NULL;
  bool      extcascade    = false;
  ListCell *option_cell   = NULL;
  char      filename[MAXPGPATH];

  foreach (option_cell, options) {
    DefElem *defel = (DefElem *)lfirst(option_cell);

    if (strcmp(defel->defname, "schema") == 0) {
      d_schema  = defel;
      extschema = defGetString(d_schema);
    } else if (strcmp(defel->defname, "new_version") == 0) {
      d_new_version = defel;
      extversion    = defGetString(d_new_version);
    } else if (strcmp(defel->defname, "cascade") == 0) {
      d_cascade  = defel;
      extcascade = defGetBoolean(d_cascade);
    }
  }

  reject_unsafe_extname(extname);
  snprintf(filename, MAXPGPATH, "%s/%s/before-create.sql",
           privileged_extensions_custom_scripts_path, extname);
  run_custom_script(filename, extname, extschema, extversion, extcascade);
}

void run_ext_after_create_script(
    char *extname, List *options,
    const char *privileged_extensions_custom_scripts_path) {
  DefElem  *d_schema      = NULL;
  DefElem  *d_new_version = NULL;
  DefElem  *d_cascade     = NULL;
  char     *extschema     = NULL;
  char     *extversion    = NULL;
  bool      extcascade    = false;
  ListCell *option_cell   = NULL;
  char      filename[MAXPGPATH];

  foreach (option_cell, options) {
    DefElem *defel = (DefElem *)lfirst(option_cell);

    if (strcmp(defel->defname, "schema") == 0) {
      d_schema  = defel;
      extschema = defGetString(d_schema);
    } else if (strcmp(defel->defname, "new_version") == 0) {
      d_new_version = defel;
      extversion    = defGetString(d_new_version);
    } else if (strcmp(defel->defname, "cascade") == 0) {
      d_cascade  = defel;
      extcascade = defGetBoolean(d_cascade);
    }
  }

  reject_unsafe_extname(extname);
  snprintf(filename, MAXPGPATH, "%s/%s/after-create.sql",
           privileged_extensions_custom_scripts_path, extname);
  run_custom_script(filename, extname, extschema, extversion, extcascade);
}
