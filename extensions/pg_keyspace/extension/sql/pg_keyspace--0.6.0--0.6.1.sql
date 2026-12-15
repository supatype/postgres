/* pg_keyspace 0.6.0 -> 0.6.1
 *
 * 0.6.1 rebuilds the extension on pgrx 0.20.1. The catalogue is the same except
 * for two functions pgrx now declares STRICT: every argument is non-nullable
 * in the Rust signature, so a NULL argument returns NULL without calling into
 * the library, the same as a fresh 0.6.1 install. The upgrade bench compares an
 * upgraded catalogue with a fresh one and fails if they differ.
 *
 * The script also lets an install already at 0.6.0 run ALTER EXTENSION
 * pg_keyspace UPDATE (which the worker does by itself when auto_upgrade is on)
 * onto the new version.
 */
ALTER FUNCTION supacache.rowcache_cached_pk_has_external(text, text[]) STRICT;
ALTER FUNCTION supacache.rowcache_put_pk(text, text[]) STRICT;
