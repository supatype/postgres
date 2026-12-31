/* pg_topics 0.2.2 -> 0.2.3
 *
 * 0.2.3 attaches and detaches partitions as the owner of the queue table, in a security-restricted
 * operation. PostgreSQL evaluates the table's CHECK constraints and index expressions there. The
 * detach of retention is no longer CONCURRENTLY, which a function cannot run, and a failed detach
 * waits longer on each try, up to 1 s, before the next tick tries again.
 */

CREATE FUNCTION topic.owner_ddl(queue oid, command text) RETURNS void
STRICT LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'owner_ddl_wrapper';
REVOKE EXECUTE ON FUNCTION topic.owner_ddl(oid, text) FROM PUBLIC;

ALTER TABLE topic.topic_config ADD COLUMN detaching_timeout_ms integer NOT NULL DEFAULT 100
    CHECK (detaching_timeout_ms BETWEEN 100 AND 1000);

CREATE OR REPLACE FUNCTION topic.ensure_partitions(schema_name text, topic text, ahead int) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET DateStyle = ISO SET TimeZone = UTC
AS $$
DECLARE
    c topic.topic_config;
    parent regclass;
    owner_name name;
    lo timestamptz;
    p text;
    existing regclass;
BEGIN
    SELECT * INTO STRICT c FROM topic.topic_config t
    WHERE t.schema_name = ensure_partitions.schema_name AND t.topic = ensure_partitions.topic;
    parent := format('%I.%I', c.schema_name, c.topic)::regclass;
    SELECT r.rolname INTO owner_name FROM pg_class k JOIN pg_roles r ON r.oid = k.relowner
    WHERE k.oid = parent AND k.relkind = 'p';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic.ensure_partitions: % is not a partitioned table', parent;
    END IF;
    FOR i IN 0..ahead LOOP
        lo := date_bin(c.partition_interval, now(), timestamptz '2000-01-01 00:00:00+00') + i * c.partition_interval;
        p := c.topic || '_p' || to_char(lo, 'YYYYMMDDHH24MISS');
        existing := to_regclass(format('%I.%I', c.schema_name, p));
        IF existing IS NOT NULL THEN
            IF NOT EXISTS (SELECT FROM pg_inherits h WHERE h.inhrelid = existing AND h.inhparent = parent) THEN
                RAISE WARNING 'topic: % exists and is not a partition of %, so % gets no partition from %',
                    existing, parent, parent, lo;
            END IF;
            CONTINUE;
        END IF;
        EXECUTE format('CREATE TABLE %I.%I (LIKE %s INCLUDING DEFAULTS INCLUDING CONSTRAINTS)', c.schema_name, p, parent);
        EXECUTE format('ALTER TABLE %I.%I OWNER TO %I', c.schema_name, p, owner_name);
        EXECUTE format('CREATE UNIQUE INDEX ON %I.%I (band, log_offset) WHERE log_offset IS NOT NULL', c.schema_name, p);
        -- ATTACH evaluates the table's CHECK constraints and index expressions, so the owner runs it.
        PERFORM topic.owner_ddl(parent, format('ALTER TABLE %s ATTACH PARTITION %I.%I FOR VALUES FROM (%L) TO (%L)',
            parent, c.schema_name, p, lo, lo + c.partition_interval));
    END LOOP;
END
$$;

CREATE OR REPLACE FUNCTION topic.retention_next(schema_name text, topic text) RETURNS text
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET DateStyle = ISO SET TimeZone = UTC
AS $$
DECLARE
    c topic.topic_config;
    parent regclass;
    pending boolean;
    since timestamptz;
BEGIN
    SELECT * INTO STRICT c FROM topic.topic_config t
    WHERE t.schema_name = retention_next.schema_name AND t.topic = retention_next.topic;
    IF clock_timestamp() < c.retention_hold_until THEN
        RETURN NULL;
    END IF;
    parent := format('%I.%I', c.schema_name, c.topic)::regclass;
    IF c.detaching IS NOT NULL AND NOT EXISTS (SELECT FROM pg_class k WHERE k.oid = c.detaching) THEN
        c.detaching := NULL;
        UPDATE topic.topic_config t SET detaching = NULL
        WHERE t.schema_name = c.schema_name AND t.topic = c.topic;
    END IF;
    IF c.detaching IS NULL THEN
        SELECT h.inhrelid, pg_get_expr(k.relpartbound, k.oid) INTO c.detaching, c.detaching_bound
        FROM pg_inherits h JOIN pg_class k ON k.oid = h.inhrelid
        CROSS JOIN LATERAL topic.partition_upper(pg_get_expr(k.relpartbound, k.oid)) b(upper)
        WHERE h.inhparent = parent AND NOT h.inhdetachpending AND b.upper < now() - c.retention_interval
        ORDER BY b.upper LIMIT 1;
        IF c.detaching IS NULL THEN
            UPDATE topic.topic_config t SET retention_held = NULL, detaching_timeout_ms = 100
            WHERE t.schema_name = c.schema_name AND t.topic = c.topic
              AND (t.retention_held IS NOT NULL OR t.detaching_timeout_ms > 100);
            RETURN NULL;
        END IF;
        since := topic.partition_upper(c.detaching_bound) + c.retention_interval;
        -- Only while the partition is attached: a dead letter is read from the topic.
        PERFORM topic.share_give_up(c.schema_name, c.topic, c.detaching, since);
        IF topic.share_hold(c.schema_name, c.topic, c.detaching, since) THEN
            UPDATE topic.topic_config t SET detaching_timeout_ms = 100
            WHERE t.schema_name = c.schema_name AND t.topic = c.topic AND t.detaching_timeout_ms > 100;
            RETURN NULL;
        END IF;
        -- A previous failed try cleared detaching but kept detaching_name. Reuse its raised wait;
        -- a different partition starts again at 100 ms.
        IF c.detaching::text IS DISTINCT FROM c.detaching_name THEN
            c.detaching_timeout_ms := 100;
        END IF;
        UPDATE topic.topic_config t
        SET detaching = c.detaching, detaching_name = c.detaching::text, detaching_bound = c.detaching_bound,
            detaching_timeout_ms = c.detaching_timeout_ms
        WHERE t.schema_name = c.schema_name AND t.topic = c.topic;
        c.detaching_name := c.detaching::text;
    END IF;

    SELECT h.inhdetachpending INTO pending FROM pg_inherits h WHERE h.inhrelid = c.detaching AND h.inhparent = parent;
    IF FOUND THEN
        RAISE LOG 'topic: retention detaches % from %', c.detaching, parent;
        -- The statement evaluates the table's CHECK constraints, so the owner runs it. DETACH
        -- CONCURRENTLY cannot run inside a function, which is why this detach is not concurrent:
        -- it locks the topic for the length of a catalogue change. Publishes queue behind that lock
        -- request, so the first try gives up after 100 ms. Failed tries double the wait, up to 1 s,
        -- and the next tick tries again. A completed detach puts the wait back to 100 ms.
        UPDATE topic.topic_config t
        SET detaching_timeout_ms = least(1000, c.detaching_timeout_ms * 2)
        WHERE t.schema_name = c.schema_name AND t.topic = c.topic;
        RETURN format('SET LOCAL lock_timeout = %L; SELECT topic.owner_ddl(%s, %L) WHERE EXISTS (
                           SELECT FROM pg_catalog.pg_inherits h
                           WHERE h.inhrelid = %s AND h.inhparent = %s)',
                      c.detaching_timeout_ms::text || 'ms', parent::oid,
                      format('ALTER TABLE %s DETACH PARTITION %s %s', parent, c.detaching,
                             CASE WHEN pending THEN 'FINALIZE' ELSE '' END),
                      c.detaching::oid, parent::oid);
    END IF;
    UPDATE topic.topic_config t SET detaching_timeout_ms = 100
    WHERE t.schema_name = c.schema_name AND t.topic = c.topic AND t.detaching_timeout_ms > 100;
    IF c.detaching::text IS DISTINCT FROM c.detaching_name
       OR EXISTS (SELECT FROM pg_inherits h WHERE h.inhrelid = c.detaching) THEN
        UPDATE topic.topic_config t SET detaching = NULL
        WHERE t.schema_name = c.schema_name AND t.topic = c.topic;
        RAISE WARNING 'topic: % was renamed or attached to another table after retention detached it from %, so retention leaves it',
            c.detaching, parent;
        RETURN NULL;
    END IF;

    EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', c.detaching);
    IF topic.retention_check(c.detaching) > 0 THEN
        PERFORM topic.owner_ddl(parent,
            format('ALTER TABLE %s ATTACH PARTITION %s %s', parent, c.detaching, c.detaching_bound));
        UPDATE topic.topic_config t SET detaching = NULL, detaching_timeout_ms = 100,
               retention_hold_until = clock_timestamp() + c.retention_interval
        WHERE t.schema_name = c.schema_name AND t.topic = c.topic;
        RAISE WARNING 'topic: % has rows with no log_offset, so retention attached it again to %', c.detaching, parent;
        RETURN NULL;
    END IF;
    -- A share group can have bound to the topic while the detach ran. A bind holds a key share lock on
    -- the positions of the bands until it commits, so this waits for one that is not committed yet.
    PERFORM FROM topic.topic_band_position p
    WHERE p.schema_name = c.schema_name AND p.topic = c.topic ORDER BY p.band FOR UPDATE;
    since := topic.partition_upper(c.detaching_bound) + c.retention_interval;
    IF topic.share_hold(c.schema_name, c.topic, c.detaching, since) THEN
        PERFORM topic.owner_ddl(parent,
            format('ALTER TABLE %s ATTACH PARTITION %s %s', parent, c.detaching, c.detaching_bound));
        RETURN NULL;
    END IF;
    UPDATE topic.topic_band_position p SET oldest_offset = f.floor
    FROM topic.retention_floor(c.schema_name, c.topic) f
    WHERE p.schema_name = c.schema_name AND p.topic = c.topic AND p.band = f.band;
    RAISE LOG 'topic: retention drops %', c.detaching;
    EXECUTE format('DROP TABLE %s', c.detaching);
    UPDATE topic.topic_config t SET detaching = NULL, detaching_timeout_ms = 100
    WHERE t.schema_name = c.schema_name AND t.topic = c.topic;
    RETURN NULL;
END
$$;

