/* pg_keyspace 0.7.2 -> 0.7.3
 *
 * The background workers now run with a fixed search order. That is in the
 * library, and in the fan-out function that the relay worker writes for itself
 * at each start, so the catalogue does not change and there is nothing to alter
 * here. Restart the server to load the new library. This script exists so that
 * ALTER EXTENSION pg_keyspace UPDATE works from 0.7.2.
 */
