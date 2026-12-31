/* pg_keyspace 0.7.3 -> 0.7.4
 *
 * MEMORY USAGE and DEBUG OBJECT now resolve keys in the caller's tenant, and
 * CLIENT LIST, CLIENT KILL, CLIENT TRACKING REDIRECT and DBSIZE stay in the
 * caller's tenant unless the connection is exempt. Read-through no longer
 * stores a row read inside a write transaction, under a transaction-scoped
 * snapshot, or through a field mask. Those are in the library, so the
 * catalogue does not change and there is nothing to alter here. Restart the
 * server to load the new library. This script exists so that
 * ALTER EXTENSION pg_keyspace UPDATE works from 0.7.3.
 */
