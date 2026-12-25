/* pg_keyspace 0.7.1 -> 0.7.2
 *
 * 0.7.2 changes only the RESP server: it bounds what a client can make it buffer, before AUTH as
 * well as after, and it serves commands and replies larger than one TLS buffer. The SQL catalogue
 * is unchanged, so there is nothing to alter; the script exists so an install that is already at
 * 0.7.1 can run ALTER EXTENSION pg_keyspace UPDATE onto the new version.
 */
