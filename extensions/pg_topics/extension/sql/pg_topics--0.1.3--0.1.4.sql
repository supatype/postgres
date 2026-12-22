/* pg_topics 0.1.3 -> 0.1.4
 *
 * 0.1.4 changes only the Kafka listener: it offers SaslHandshake v0 as well as v1, so librdkafka
 * before 2.11.1 logs in, and it refuses DeleteTopics, AlterConfigs and IncrementalAlterConfigs on a
 * queue table that supatype push manages, and CreateTopics in the topics schema. The SQL catalogue
 * is unchanged, so there is nothing to alter; the script exists so an install that is already at
 * 0.1.3 can run ALTER EXTENSION pg_topics UPDATE onto the new version.
 */
