/* pg_keyspace 0.6.2 -> 0.7.0
 *
 * 0.7.0 makes the invalidation worker announce every committed write on the
 * supacache:table_changes channel, drops cached rows on TRUNCATE, runs the
 * worker in every database that has the extension, and keeps each database's
 * feed epoch in shared memory across pool handovers. The SQL catalogue is
 * unchanged, so there is nothing to alter; the script exists so an install
 * that is already at 0.6.2 can run ALTER EXTENSION pg_keyspace UPDATE onto
 * the new version.
 */
