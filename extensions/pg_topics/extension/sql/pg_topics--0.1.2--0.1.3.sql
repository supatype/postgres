/* pg_topics 0.1.2 -> 0.1.3
 *
 * 0.1.3 gives each sync a tombstone table <topic>t. It remembers the newest tombstone the sync
 * applied per key, so a record older than the tombstone that arrives in a later batch, or from
 * retry_errors, no longer makes the deleted row again. attach makes the table. A sync attached
 * before this version gets its table from the sync itself on its next batch, so this script makes
 * no tenant table: a table made here would become a member of the extension.
 *
 * 0.1.3 also records where a sync stopped on an error outside SQLSTATE class 22 and 23, in
 * four new topic_config columns, and topic.health() reports it in three new columns.
 */

-- The tombstone table <topic>t remembers, per sync key, the newest tombstone the sync applied, so a
-- record older than that tombstone that arrives later does not make the row again. Its key column
-- has the type of the sync key column, so it matches keys with the base table's own equality.
CREATE FUNCTION topic.ensure_tombstone_table(s text, t text, base regclass, sync_key text, base_owner name, strict boolean)
RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    key_type text;
    found_kind "char";
    found_owner name;
    found_shape text[];
    memory regclass := to_regclass(format('%I.%I', s, t || 't'));
BEGIN
    SELECT format_type(a.atttypid, a.atttypmod) INTO key_type
    FROM pg_attribute a WHERE a.attrelid = base AND a.attname = sync_key AND a.attnum > 0 AND NOT a.attisdropped;
    IF memory IS NULL THEN
        EXECUTE format(
            'CREATE TABLE %I.%I (
                key          %s          NOT NULL PRIMARY KEY,
                published_at timestamptz NOT NULL,
                band         smallint    NOT NULL,
                log_offset   bigint      NOT NULL
            )', s, t || 't', key_type);
        EXECUTE format('CREATE INDEX ON %I.%I (published_at)', s, t || 't');
        EXECUTE format('ALTER TABLE %I.%I OWNER TO %I', s, t || 't', base_owner);
        RETURN;
    END IF;
    SELECT k.relkind, r.rolname INTO found_kind, found_owner
    FROM pg_class k JOIN pg_roles r ON r.oid = k.relowner WHERE k.oid = memory;
    SELECT array_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
                      || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END ORDER BY a.attnum)
    INTO found_shape
    FROM pg_attribute a WHERE a.attrelid = memory AND a.attnum > 0 AND NOT a.attisdropped;
    IF found_kind IS DISTINCT FROM 'r' OR found_owner IS DISTINCT FROM base_owner
       OR found_shape IS DISTINCT FROM ARRAY[
           'key ' || key_type || ' NOT NULL', 'published_at timestamp with time zone NOT NULL',
           'band smallint NOT NULL', 'log_offset bigint NOT NULL']
       OR NOT EXISTS (SELECT FROM pg_constraint k WHERE k.conrelid = memory AND k.contype = 'p'
                      AND pg_get_constraintdef(k.oid) = 'PRIMARY KEY (key)') THEN
        IF strict THEN
            RAISE EXCEPTION 'topic.attach: table %.% exists. Its shape or its owner does not match the tombstone table pg_topics expects.',
                s, t || 't'
                USING HINT = format('Drop it, or give it the columns key %s PRIMARY KEY, published_at timestamptz, band smallint and log_offset bigint, all NOT NULL, and the owner %s, then attach again.',
                                    key_type, base_owner);
        END IF;
        RAISE WARNING 'topic: table %.% does not match the tombstone table pg_topics expects, so the sync of %.% stops at its next batch',
            s, t || 't', s, t;
    END IF;
END
$$;

-- The oldest published_at a record that reaches the sync from the queue can still have. Every queue
-- row lives in a partition, retention only drops partitions, and a new partition never starts
-- before the current one, so this is the lowest bound of the partitions that exist, including one
-- that retention is detaching and may attach again. NULL when a bound is not a plain timestamp, so
-- the caller then forgets nothing.
CREATE FUNCTION topic.sync_tombstone_floor(schema_name text, topic text) RETURNS timestamptz
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp SET DateStyle = ISO SET TimeZone = UTC
AS $$
DECLARE
    c topic.topic_config;
    bounds text[];
BEGIN
    SELECT * INTO STRICT c FROM topic.topic_config t
    WHERE t.schema_name = sync_tombstone_floor.schema_name AND t.topic = sync_tombstone_floor.topic;
    SELECT array_agg(pg_get_expr(k.relpartbound, k.oid)) INTO bounds
    FROM pg_inherits h JOIN pg_class k ON k.oid = h.inhrelid
    WHERE h.inhparent = to_regclass(format('%I.%I', c.schema_name, c.topic));
    IF c.detaching IS NOT NULL THEN
        bounds := bounds || c.detaching_bound;
    END IF;
    IF bounds IS NULL OR EXISTS (SELECT FROM unnest(bounds) b
                                 WHERE b IS NULL OR b !~ '^FOR VALUES FROM \(''[^'']+''\) TO ') THEN
        RETURN NULL;
    END IF;
    RETURN (SELECT min(substring(b FROM '^FOR VALUES FROM \(''([^'']+)''\)')::timestamptz) FROM unnest(bounds) b);
END
$$;

CREATE OR REPLACE FUNCTION topic.attach(
    base regclass,
    sync_key text,
    band_count int DEFAULT 4,
    retention interval DEFAULT '7 days',
    min_durability text DEFAULT 'durable'
) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    who text := topic.caller();
    s text;
    t text;
    base_owner name;
    queue_owner name;
    grp text;
    errors regclass;
    errors_kind "char";
    errors_owner name;
    errors_shape text[];
BEGIN
    base_owner := topic.sync_base_owner(base, attach.sync_key);
    SELECT n.nspname, k.relname || '_q' INTO s, t
    FROM pg_class k JOIN pg_namespace n ON n.oid = k.relnamespace WHERE k.oid = attach.base;
    IF NOT has_schema_privilege(who, s, 'CREATE') THEN
        RAISE EXCEPTION 'topic.attach: role % has no CREATE privilege on schema %', who, s USING ERRCODE = '42501';
    END IF;
    IF NOT EXISTS (SELECT FROM topic.topic_config c WHERE c.schema_name = s AND c.topic = t) THEN
        PERFORM topic.create_topic(s || '.' || t, band_count, retention, min_durability);
    END IF;
    SELECT r.rolname INTO queue_owner FROM pg_class k JOIN pg_roles r ON r.oid = k.relowner
    WHERE k.oid = format('%I.%I', s, t)::regclass;
    IF NOT pg_has_role(who, queue_owner, 'USAGE') THEN
        RAISE EXCEPTION 'topic.attach: role % is not a member of %, the owner of %.%', who, queue_owner, s, t
            USING ERRCODE = '42501';
    END IF;

    errors := to_regclass(format('%I.%I', s, t || 'e'));
    IF errors IS NOT NULL THEN
        SELECT k.relkind, r.rolname INTO errors_kind, errors_owner
        FROM pg_class k JOIN pg_roles r ON r.oid = k.relowner WHERE k.oid = errors;
        SELECT array_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
                          || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END ORDER BY a.attnum)
        INTO errors_shape
        FROM pg_attribute a WHERE a.attrelid = errors AND a.attnum > 0 AND NOT a.attisdropped;
        IF errors_kind IS DISTINCT FROM 'r' OR errors_owner IS DISTINCT FROM base_owner
           OR errors_shape IS DISTINCT FROM ARRAY[
               'band smallint NOT NULL', 'log_offset bigint NOT NULL', 'seq bigint NOT NULL',
               'key character varying(40)', 'value jsonb', 'headers jsonb',
               'published_by name NOT NULL', 'published_at timestamp with time zone NOT NULL',
               'producer_timestamp timestamp with time zone', 'failed_at timestamp with time zone NOT NULL',
               'error text NOT NULL']
           OR NOT EXISTS (SELECT FROM pg_constraint k WHERE k.conrelid = errors AND k.contype = 'p'
                          AND pg_get_constraintdef(k.oid) = 'PRIMARY KEY (band, log_offset)') THEN
            RAISE EXCEPTION 'topic.attach: table %.% exists. Its shape or its owner does not match the error table pg_topics expects.',
                s, t || 'e'
                USING HINT = 'Drop it, or make its columns, primary key and owner match, then attach again.';
        END IF;
    ELSE
        EXECUTE format(
            'CREATE TABLE %I.%I (
                band               smallint    NOT NULL,
                log_offset         bigint      NOT NULL,
                seq                bigint      NOT NULL,
                key                varchar(40),
                value              jsonb,
                headers            jsonb,
                published_by       name        NOT NULL,
                published_at       timestamptz NOT NULL,
                producer_timestamp timestamptz,
                failed_at          timestamptz NOT NULL DEFAULT now(),
                error              text        NOT NULL,
                PRIMARY KEY (band, log_offset)
            )', s, t || 'e');
        EXECUTE format('CREATE INDEX ON %I.%I (failed_at)', s, t || 'e');
        EXECUTE format('ALTER TABLE %I.%I OWNER TO %I', s, t || 'e', base_owner);
    END IF;
    PERFORM topic.ensure_tombstone_table(s, t, base, attach.sync_key, base_owner, true);

    grp :='__pg_topics_sync:' || s || '.' || t;
    UPDATE topic.topic_config c SET sync_table = base, sync_key = attach.sync_key, sync_enabled = true
    WHERE c.schema_name = s AND c.topic = t;
    INSERT INTO topic.topic_groups (group_name, owner_role) VALUES (grp, base_owner);
    INSERT INTO topic.topic_offsets (schema_name, topic, group_name, band, owner_role, committed_offset)
    SELECT p.schema_name, p.topic, grp, p.band, base_owner, p.oldest_offset
    FROM topic.topic_band_position p WHERE p.schema_name = s AND p.topic = t;
    RETURN s || '.' || t;
END
$$;

REVOKE EXECUTE ON FUNCTION topic.ensure_tombstone_table(text, text, regclass, text, name, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.sync_tombstone_floor(text, text) FROM PUBLIC;

ALTER TABLE topic.topic_config
    ADD COLUMN sync_stalled_since timestamptz,
    ADD COLUMN sync_stalled_band smallint,
    ADD COLUMN sync_stalled_at_offset bigint,
    ADD COLUMN sync_stalled_error text;

DROP FUNCTION topic.health();
CREATE FUNCTION topic.health() RETURNS TABLE (
    schema_name text,
    topic text,
    backlog_age interval,
    stamped_at timestamptz,
    partition_headroom interval,
    listener_bound boolean,
    duplicate boolean,
    syncrep_waiting boolean,
    ok boolean,
    sync_stalled_since timestamptz,
    sync_stalled_at_offset bigint,
    sync_stalled_error text
)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    WITH listener AS (
        SELECT coalesce(bool_or(query LIKE 'listening on port%'), false) AS bound
        FROM pg_catalog.pg_stat_activity
        WHERE backend_type = 'pg_topics listener' AND datname = current_database()),
    syncrep AS (
        SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_activity WHERE wait_event = 'SyncRep') AS waiting),
    duplicates AS (SELECT DISTINCT d.schema_name, d.topic FROM topic.duplicate_offsets() d)
    SELECT c.schema_name, c.topic, c.backlog_age, c.stamped_at, h.headroom, listener.bound,
           dd.schema_name IS NOT NULL, syncrep.waiting,
           to_regclass(format('%I.%I', c.schema_name, c.topic)) IS NOT NULL
               AND now() - c.stamped_at <= c.max_backlog_age / 2
               AND coalesce(h.headroom, interval '0') >= least(interval '1 day', c.partition_interval)
               AND listener.bound
               AND dd.schema_name IS NULL
               AND NOT syncrep.waiting
               AND c.sync_stalled_since IS NULL,
           c.sync_stalled_since, c.sync_stalled_at_offset, c.sync_stalled_error
    FROM topic.topic_config c
    LEFT JOIN topic.partition_headroom h ON h.schema_name = c.schema_name AND h.topic = c.topic
    LEFT JOIN duplicates dd ON dd.schema_name = c.schema_name AND dd.topic = c.topic
    CROSS JOIN listener CROSS JOIN syncrep
$$;
REVOKE EXECUTE ON FUNCTION topic.health() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION topic.health() TO pg_monitor;
