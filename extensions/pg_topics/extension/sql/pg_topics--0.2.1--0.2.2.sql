/* pg_topics 0.2.1 -> 0.2.2
 *
 * 0.2.2 lets the server stop while a stamper or the sync worker waits for a synchronous standby that
 * is gone. The SQL catalogue is unchanged, so there is nothing to alter; the script exists so an
 * install that is already at 0.2.1 can run ALTER EXTENSION pg_topics UPDATE onto the new version.
 */
