#include "extension_custom_scripts.h"

#include "utils.h"

// Prevent recursively running custom scripts
static bool running_custom_script = false;

// The values of a CREATE EXTENSION statement that reach a custom script.
typedef struct {
  const char *extname;
  const char *extschema;
  const char *extversion;
  bool        extcascade;
} create_ext_values;

typedef struct {
  const char *name;
  const char *value;
} script_marker;

// A marker stands for a SQL value, NULL when the statement did not give one.
static const char *sql_value(const char *str) {
  return str == NULL ? "null" : quote_literal_cstr(str);
}

// Fills the markers in one pass over the script, so that a value is never
// searched for markers itself.
static void fill_markers(StringInfo out, const char *script,
                         const script_marker *markers, size_t total) {
  const char *at = script;

  while (*at != '\0') {
    const script_marker *found = NULL;

    for (size_t i = 0; i < total && found == NULL; i++) {
      if (strncmp(at, markers[i].name, strlen(markers[i].name)) == 0) {
        found = &markers[i];
      }
    }

    if (found == NULL) {
      appendStringInfoChar(out, *at++);
    } else {
      appendStringInfoString(out, found->value);
      at += strlen(found->name);
    }
  }
}

// Appends the script to `out`, or returns false when there is no such file.
static bool read_script(const char *filename, StringInfo out) {
  FILE *file = AllocateFile(filename, PG_BINARY_R);
  char  chunk[4096];
  size_t length;

  if (file == NULL) {
    if (errno == ENOENT) {
      return false;
    }
    ereport(ERROR, (errcode_for_file_access(),
                    errmsg("could not open file \"%s\": %m", filename)));
  }

  while ((length = fread(chunk, 1, sizeof(chunk), file)) > 0) {
    appendBinaryStringInfo(out, chunk, length);
  }

  if (ferror(file)) {
    ereport(ERROR, (errcode_for_file_access(),
                    errmsg("could not read file \"%s\": %m", filename)));
  }

  FreeFile(file);
  pg_verifymbstr(out->data, out->len, false);
  return true;
}

// The script runs as the superuser, so it must not resolve an unqualified name
// to an object the caller controls. A new GUC nest level pins the search order
// for the duration of the script and is unwound afterwards, on error too, so the
// caller's own search_path is restored.
static void execute_script(const char *sql) {
  char *safe_search_path = pg_guard_fixed_search_path();
  int   save_nestlevel   = NewGUCNestLevel();
  set_config_option("search_path", safe_search_path, PGC_USERSET, PGC_S_SESSION,
                    GUC_ACTION_SAVE, true, ERROR, false);

  PG_TRY();
  {
    int rc = SPI_execute(sql, false, 0);
    if (rc < 0) {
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
}

static void run_custom_script(const char             *filename,
                              const create_ext_values *values) {
  if (running_custom_script) {
    return;
  }

  StringInfoData script;
  initStringInfo(&script);
  if (!read_script(filename, &script)) {
    return;
  }

  const script_marker markers[] = {
      {"@extname@", sql_value(values->extname)},
      {"@extschema@", sql_value(values->extschema)},
      {"@extversion@", sql_value(values->extversion)},
      {"@extcascade@", values->extcascade ? "true" : "false"},
  };
  StringInfoData sql;
  initStringInfo(&sql);
  fill_markers(&sql, script.data, markers, lengthof(markers));

  running_custom_script = true;
  PushActiveSnapshot(GetTransactionSnapshot());
  SPI_connect();
  execute_script(sql.data);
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

// Extension names and versions are letters, digits and `_ . - +`. A schema may
// also hold spaces and letters outside ASCII. Anything else is refused, since
// these values are written into SQL scripts.
static void reject_unexpected_characters(const char *what, const char *value,
                                         bool is_schema) {
  static const char allowed[] = "abcdefghijklmnopqrstuvwxyz"
                                "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                                "0123456789_.-+";

  if (value == NULL) {
    return;
  }

  for (const char *at = value; *at != '\0'; at++) {
    bool in_schema_only = *at == ' ' || IS_HIGHBIT_SET(*at);

    if (strchr(allowed, *at) == NULL && !(is_schema && in_schema_only)) {
      ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                      errmsg("invalid %s: \"%s\"", what, value)));
    }
  }
}

// Reads the values of the statement, and refuses them before any script runs.
static create_ext_values read_create_values(const char *extname, List *options) {
  create_ext_values values      = {.extname = extname};
  ListCell         *option_cell = NULL;

  foreach (option_cell, options) {
    DefElem *defel = (DefElem *)lfirst(option_cell);

    if (strcmp(defel->defname, "schema") == 0) {
      values.extschema = defGetString(defel);
    } else if (strcmp(defel->defname, "new_version") == 0) {
      values.extversion = defGetString(defel);
    } else if (strcmp(defel->defname, "cascade") == 0) {
      values.extcascade = defGetBoolean(defel);
    }
  }

  reject_unexpected_characters("extension name", values.extname, false);
  reject_unexpected_characters("schema name", values.extschema, true);
  reject_unexpected_characters("extension version", values.extversion, false);
  return values;
}

void run_global_before_create_script(
    char *extname, List *options,
    const char *privileged_extensions_custom_scripts_path) {
  create_ext_values values = read_create_values(extname, options);
  char              filename[MAXPGPATH];

  snprintf(filename, MAXPGPATH, "%s/before-create.sql",
           privileged_extensions_custom_scripts_path);
  run_custom_script(filename, &values);
}

// Runs one of the scripts in the directory named after the extension.
static void run_ext_script(const char *script, char *extname, List *options,
                           const char *scripts_path) {
  create_ext_values values = read_create_values(extname, options);
  char              filename[MAXPGPATH];

  reject_unsafe_extname(extname);
  snprintf(filename, MAXPGPATH, "%s/%s/%s", scripts_path, extname, script);
  run_custom_script(filename, &values);
}

void run_ext_before_create_script(
    char *extname, List *options,
    const char *privileged_extensions_custom_scripts_path) {
  run_ext_script("before-create.sql", extname, options,
                 privileged_extensions_custom_scripts_path);
}

void run_ext_after_create_script(
    char *extname, List *options,
    const char *privileged_extensions_custom_scripts_path) {
  run_ext_script("after-create.sql", extname, options,
                 privileged_extensions_custom_scripts_path);
}
