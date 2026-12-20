/* pg_keyspace 0.7.0 -> 0.7.1
 *
 * 0.7.1 tells the invalidation pool when a database gets the extension, so a
 * database that installs it after the server started gets its slot and its
 * table-change feed without a restart. Before, a worker that had probed the
 * database and marked it idle never looked at it again.
 *
 * CREATE EXTENSION calls supacache.rowcache_announce_database() at the end of
 * the install script; this does the same for an install updated in place.
 */

CREATE FUNCTION supacache."rowcache_announce_database"() RETURNS bool /* bool */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'rowcache_announce_database_wrapper';

SELECT supacache.rowcache_announce_database();
