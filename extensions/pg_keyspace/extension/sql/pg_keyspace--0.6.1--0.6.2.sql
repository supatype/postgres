/* pg_keyspace 0.6.1 -> 0.6.2
 *
 * 0.6.2 fixes the shared-memory seqlock fences in the Rust store so readers
 * on weakly ordered CPUs (arm64) cannot observe a spliced value. The SQL
 * catalogue is unchanged, so there is nothing to alter; the script exists so
 * an install that is already at 0.6.1 can run ALTER EXTENSION pg_keyspace
 * UPDATE onto the new version.
 */
