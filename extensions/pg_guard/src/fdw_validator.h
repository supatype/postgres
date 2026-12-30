#ifndef FDW_VALIDATOR_H
#define FDW_VALIDATOR_H

#include "pg_prelude.h"

// Refuses a validator that is not a C function.
extern void require_c_validator(List *func_options);

// Refuses a wrapper on postgres_fdw's handler that does not use its validator.
extern void require_postgres_fdw_validator(const char *fdwname);

#endif
