/* pg_topics 0.1.1 -> 0.1.2
 *
 * 0.1.2 fixes the partition worker's connect error path so the extension builds
 * on PostgreSQL 18. The SQL catalogue is unchanged, so there is nothing to
 * alter; the script exists so an install that is already at 0.1.1 can run
 * ALTER EXTENSION pg_topics UPDATE onto the new version.
 */
