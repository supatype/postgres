/* pg_topics 0.1.4 -> 0.2.0
 *
 * 0.2.0 adds share groups: many members read one band, each record is acknowledged on its own, and
 * a record that fails delivery_limit times is copied to topic.share_dead. It adds delayed publish
 * (topic.publish gets not_before, and the stamper moves due rows from topic.scheduled), and retention
 * keeps a partition while a share group has an unfinished record in it.
 *
 * topic.publish and topic.health() change their signature or result, so this script drops them and
 * makes them again, with the grants they had. A view or a SQL-standard function that depends on one
 * of them must be dropped before the update. Run the update right after the restart: until then
 * the workers of 0.2.0 find the 0.1.4 catalogue and log an error each second.
 */

ALTER TABLE topic.topic_config ADD COLUMN retention_held text;
-- The longest that a share group holds retention on the topic. NULL sets no limit.
ALTER TABLE topic.topic_config ADD COLUMN max_share_hold interval DEFAULT '7 days' CHECK (max_share_hold BETWEEN interval '0' AND interval '100 years');

-- Share groups (KIP-932): many members read one band, and each record is acknowledged on its own.
CREATE TABLE topic.share_groups (
    group_name     text     NOT NULL,
    owner_role     name     NOT NULL,
    lock_duration  interval NOT NULL DEFAULT '30 seconds' CHECK (lock_duration > interval '0'),
    delivery_limit int      NOT NULL DEFAULT 5 CHECK (delivery_limit >= 1),
    max_in_flight  int      NOT NULL DEFAULT 2000 CHECK (max_in_flight BETWEEN 1 AND 10000),
    backoff        interval NOT NULL DEFAULT '10 seconds' CHECK (backoff >= interval '0'),
    -- How long an unfinished record may hold retention. NULL sets no limit of its own. The
    -- max_share_hold of the topic applies too.
    max_hold       interval DEFAULT '7 days' CHECK (max_hold BETWEEN interval '0' AND interval '100 years'),
    -- Each owner has its own names.
    PRIMARY KEY (owner_role, group_name)
);

-- Every record below start_offset is finished, and it moves up only when the window widens.
-- end_offset is the next record not yet in the window.
CREATE TABLE topic.share_positions (
    schema_name  text     NOT NULL,
    topic        text     NOT NULL,
    owner_role   name     NOT NULL,
    group_name   text     NOT NULL,
    band         smallint NOT NULL,
    start_offset bigint   NOT NULL,
    end_offset   bigint   NOT NULL,
    PRIMARY KEY (schema_name, topic, owner_role, group_name, band),
    FOREIGN KEY (owner_role, group_name)
        REFERENCES topic.share_groups (owner_role, group_name) ON DELETE CASCADE,
    FOREIGN KEY (schema_name, topic, band)
        REFERENCES topic.topic_band_position (schema_name, topic, band) ON DELETE CASCADE
) WITH (fillfactor = 50);

-- The unfinished records of each window. A finished record leaves no row.
CREATE TABLE topic.share_records (
    schema_name    text        NOT NULL,
    topic          text        NOT NULL,
    owner_role     name        NOT NULL,
    group_name     text        NOT NULL,
    band           smallint    NOT NULL,
    log_offset     bigint      NOT NULL,
    state          text        NOT NULL CHECK (state IN ('available', 'acquired')),
    delivery_count int         NOT NULL,
    member_id      text,
    lock_until     timestamptz,
    available_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (schema_name, topic, owner_role, group_name, band, log_offset),
    FOREIGN KEY (schema_name, topic, owner_role, group_name, band)
        REFERENCES topic.share_positions (schema_name, topic, owner_role, group_name, band) ON DELETE CASCADE
);

CREATE INDEX share_records_available ON topic.share_records
    (schema_name, topic, owner_role, group_name, available_at, log_offset)
    WHERE state = 'available';
CREATE INDEX share_records_acquired ON topic.share_records (schema_name, topic, owner_role, group_name, lock_until)
    WHERE state = 'acquired';

-- Dead letters are copies, so they outlive retention.
CREATE TABLE topic.share_dead (
    schema_name    text        NOT NULL,
    topic          text        NOT NULL,
    owner_role     name        NOT NULL,
    group_name     text        NOT NULL,
    band           smallint    NOT NULL,
    log_offset     bigint      NOT NULL,
    key            varchar(40),
    value          jsonb,
    headers        jsonb,
    published_at   timestamptz,
    delivery_count int         NOT NULL,
    reason         text        NOT NULL,
    archived_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (schema_name, topic, owner_role, group_name, band, log_offset),
    FOREIGN KEY (owner_role, group_name)
        REFERENCES topic.share_groups (owner_role, group_name) ON DELETE CASCADE,
    FOREIGN KEY (schema_name, topic)
        REFERENCES topic.topic_config (schema_name, topic) ON DELETE CASCADE
);

-- Delayed publishes wait here until the stamper moves them into the topic.
CREATE TABLE topic.scheduled (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_name  text        NOT NULL,
    topic        text        NOT NULL,
    band         smallint    NOT NULL CHECK (band >= 0),
    key          varchar(40),
    value        jsonb,
    headers      jsonb,
    not_before   timestamptz NOT NULL,
    published_by name        NOT NULL DEFAULT current_user,
    FOREIGN KEY (schema_name, topic)
        REFERENCES topic.topic_config (schema_name, topic) ON DELETE CASCADE
);

CREATE INDEX scheduled_due ON topic.scheduled (schema_name, topic, not_before, id);

-- Delayed publishes that could not be inserted as their publisher, with the error.
CREATE TABLE topic.scheduled_failed (
    id           bigint      PRIMARY KEY,
    schema_name  text        NOT NULL,
    topic        text        NOT NULL,
    band         smallint    NOT NULL,
    key          varchar(40),
    value        jsonb,
    headers      jsonb,
    not_before   timestamptz NOT NULL,
    published_by name        NOT NULL,
    error        text        NOT NULL,
    failed_at    timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (schema_name, topic)
        REFERENCES topic.topic_config (schema_name, topic) ON DELETE CASCADE
);

CREATE INDEX scheduled_failed_topic ON topic.scheduled_failed (schema_name, topic);

ALTER TABLE topic.share_groups ENABLE ROW LEVEL SECURITY;
ALTER TABLE topic.share_positions ENABLE ROW LEVEL SECURITY;
ALTER TABLE topic.share_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE topic.share_dead ENABLE ROW LEVEL SECURITY;
ALTER TABLE topic.scheduled ENABLE ROW LEVEL SECURITY;
ALTER TABLE topic.scheduled_failed ENABLE ROW LEVEL SECURITY;
CREATE POLICY owner_reads ON topic.share_groups FOR SELECT
    USING (coalesce(pg_catalog.pg_has_role(current_user, pg_catalog.to_regrole(pg_catalog.quote_ident(owner_role)), 'USAGE'), false));
-- The subquery reads share_groups under its own policy, so it finds only the caller's groups.
CREATE POLICY owner_reads ON topic.share_positions FOR SELECT
    USING (EXISTS (SELECT FROM topic.share_groups g
                   WHERE g.owner_role = share_positions.owner_role AND g.group_name = share_positions.group_name));
CREATE POLICY owner_reads ON topic.share_records FOR SELECT
    USING (EXISTS (SELECT FROM topic.share_groups g
                   WHERE g.owner_role = share_records.owner_role AND g.group_name = share_records.group_name));
-- How a share group is named when its name alone does not say which one: the owner, quoted as an
-- identifier so that it holds no bare dot, then the name.
CREATE FUNCTION topic.share_group_name(owner_role name, group_name text) RETURNS text
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT quote_ident($1) || '.' || $2
$$;

-- Whether the caller is a member of the role.
CREATE FUNCTION topic.caller_is_member(role_name name) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT coalesce(pg_has_role(topic.caller(), to_regrole(quote_ident($1)), 'USAGE'), false)
$$;

-- Whether the role may consume the topic: SELECT on the queue table, as for any consumer.
CREATE FUNCTION topic.may_consume(who name, s text, t text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT coalesce((SELECT has_table_privilege(to_regrole(quote_ident(who)), k.oid, 'SELECT')
                     FROM pg_class k JOIN pg_namespace n ON n.oid = k.relnamespace
                     WHERE n.nspname = s AND k.relname = t), false)
$$;

-- Whether the current user reads the dead letters of a group of this owner. A dead letter is a copy
-- made as the topic owner, so it cannot be filtered row by row: a reader that row level security on
-- the queue applies to reads none.
CREATE FUNCTION topic.reads_share_dead(group_owner name, s text, t text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT topic.may_consume(group_owner, s, t)
       AND NOT coalesce((SELECT row_security_active(k.oid) FROM pg_class k
                         JOIN pg_namespace n ON n.oid = k.relnamespace
                         WHERE n.nspname = s AND k.relname = t), true)
$$;

-- Whether the role has the rights of the owner of the topic's queue table.
CREATE FUNCTION topic.has_topic_owner(who name, s text, t text) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT coalesce(pg_has_role(who,
        (SELECT k.relowner FROM pg_class k JOIN pg_namespace n ON n.oid = k.relnamespace
         WHERE n.nspname = s AND k.relname = t), 'USAGE'), false)
$$;

-- The owner of the topic reads its dead letters. So does a member of a group's owner, while that owner
-- may consume the topic and row level security on the queue does not apply to the member.
CREATE POLICY owner_reads ON topic.share_dead FOR SELECT
    USING (topic.has_topic_owner(current_user, schema_name, topic)
        OR EXISTS (SELECT FROM topic.share_groups g
                   WHERE g.owner_role = share_dead.owner_role AND g.group_name = share_dead.group_name
                     AND topic.reads_share_dead(g.owner_role, share_dead.schema_name, share_dead.topic)));
CREATE POLICY owner_reads ON topic.scheduled FOR SELECT
    USING (coalesce(pg_catalog.pg_has_role(current_user, pg_catalog.to_regrole(pg_catalog.quote_ident(published_by)), 'USAGE'), false)
        OR topic.has_topic_owner(current_user, schema_name, topic));
CREATE POLICY owner_reads ON topic.scheduled_failed FOR SELECT
    USING (coalesce(pg_catalog.pg_has_role(current_user, pg_catalog.to_regrole(pg_catalog.quote_ident(published_by)), 'USAGE'), false)
        OR topic.has_topic_owner(current_user, schema_name, topic));
-- A delayed publish needs the same rights as an immediate one, and cannot name another publisher.
CREATE POLICY publisher_inserts ON topic.scheduled FOR INSERT
    WITH CHECK (
        published_by = current_user
        AND band < topic.band_count(schema_name, topic)
        AND pg_catalog.has_column_privilege(current_user, pg_catalog.to_regclass(pg_catalog.format('%I.%I', schema_name, topic)), 'band', 'INSERT')
        AND pg_catalog.has_column_privilege(current_user, pg_catalog.to_regclass(pg_catalog.format('%I.%I', schema_name, topic)), 'key', 'INSERT')
        AND pg_catalog.has_column_privilege(current_user, pg_catalog.to_regclass(pg_catalog.format('%I.%I', schema_name, topic)), 'value', 'INSERT')
        AND pg_catalog.has_column_privilege(current_user, pg_catalog.to_regclass(pg_catalog.format('%I.%I', schema_name, topic)), 'headers', 'INSERT'));

CREATE FUNCTION topic.partition_highest(schema_name text, topic text, partition oid)
RETURNS TABLE (band smallint, highest bigint)
STRICT
SET search_path TO pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'partition_highest_wrapper';

CREATE FUNCTION topic.share_bury(schema_name text, topic text, owner_role text, group_name text, band smallint,
                                 offsets bigint[], delivery_counts int[], reason text)
RETURNS void
STRICT
SET search_path TO pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'share_bury_wrapper';

CREATE FUNCTION topic.share_missing(schema_name text, topic text, bands smallint[], offsets bigint[])
RETURNS TABLE (band smallint, log_offset bigint)
STRICT
SET search_path TO pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'share_missing_wrapper';

CREATE FUNCTION topic.scheduled_insert(schema_name text, topic text, publisher text, bands smallint[], keys text[],
                                       payloads jsonb[], headers jsonb[])
RETURNS void
STRICT
SET search_path TO pg_catalog, pg_temp
LANGUAGE c AS 'MODULE_PATHNAME', 'scheduled_insert_wrapper';

-- The grants on the two functions that are dropped below, such as the SQL editor's on health().
SELECT pg_catalog.set_config('pg_topics.upgrade_acl', (
    SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
        'function', p.proname, 'role', r.rolname, 'grantable', a.is_grantable))
    FROM pg_catalog.pg_proc p
    CROSS JOIN LATERAL pg_catalog.aclexplode(coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))) a
    LEFT JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
    WHERE p.pronamespace = 'topic'::pg_catalog.regnamespace AND p.proname IN ('publish', 'health')
      AND a.grantee <> p.proowner)::text, true);

DROP FUNCTION topic.publish(text, jsonb, text, jsonb);
DROP FUNCTION topic.health();

CREATE FUNCTION topic.publish(topic text, value jsonb, key text DEFAULT NULL, headers jsonb DEFAULT NULL,
                              not_before timestamptz DEFAULT NULL)
RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(publish.topic, '.', 1);
    t text := substr(publish.topic, length(s) + 2);
    n int := topic.band_count(s, t);
    rr bigint;
    b int;
BEGIN
    IF n IS NULL THEN
        RAISE EXCEPTION 'topic.publish: topic % does not exist', publish.topic;
    END IF;
    IF key IS NULL THEN
        rr := coalesce(nullif(current_setting('pg_topics.round_robin', true), ''), '0')::bigint;
        PERFORM set_config('pg_topics.round_robin', (rr + 1)::text, false);
        b := rr % n;
    ELSE
        b := topic.band_for(key, n);
    END IF;
    IF not_before > clock_timestamp() THEN
        INSERT INTO topic.scheduled (schema_name, topic, band, key, value, headers, not_before)
        VALUES (s, t, b, key, value, headers, not_before);
        RETURN;
    END IF;
    EXECUTE format('INSERT INTO %I.%I (band, key, value, headers) VALUES ($1, $2, $3, $4)', s, t)
        USING b, key, value, headers;
END
$$;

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
    sync_stalled_error text,
    retention_held text,
    share_dead bigint,
    share_expired bigint,
    scheduled_due bigint,
    scheduled_overdue_age interval,
    scheduled_failed bigint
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
               AND c.sync_stalled_since IS NULL
               AND due.rows <= current_setting('pg_topics.scheduled_due_limit')::bigint,
           c.sync_stalled_since, c.sync_stalled_at_offset, c.sync_stalled_error, c.retention_held,
           dead.letters, dead.expired,
           due.rows, now() - due.oldest,
           (SELECT count(*) FROM topic.scheduled_failed f WHERE f.schema_name = c.schema_name AND f.topic = c.topic)
    FROM topic.topic_config c
    LEFT JOIN topic.partition_headroom h ON h.schema_name = c.schema_name AND h.topic = c.topic
    LEFT JOIN duplicates dd ON dd.schema_name = c.schema_name AND dd.topic = c.topic
    CROSS JOIN listener CROSS JOIN syncrep
    CROSS JOIN LATERAL (SELECT count(*) AS rows, min(x.not_before) AS oldest FROM topic.scheduled x
                        WHERE x.schema_name = c.schema_name AND x.topic = c.topic AND x.not_before <= now()) due
    CROSS JOIN LATERAL (SELECT count(*) AS letters, count(*) FILTER (WHERE d.reason = 'retention') AS expired
                        FROM topic.share_dead d WHERE d.schema_name = c.schema_name AND d.topic = c.topic) dead
$$;

-- The upper bound of a range partition, from the text of its bound. NULL when it has none.
CREATE FUNCTION topic.partition_upper(bound text) RETURNS timestamptz
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT substring($1 FROM ' TO \(''([^'']+)''\)$')::timestamptz
$$;

CREATE OR REPLACE VIEW topic.partition_headroom AS
    SELECT c.schema_name, c.topic, max(b.upper) - now() AS headroom
    FROM topic.topic_config c
    JOIN pg_catalog.pg_inherits h
      ON h.inhparent = to_regclass(format('%I.%I', c.schema_name, c.topic))
    JOIN pg_catalog.pg_class k ON k.oid = h.inhrelid
    CROSS JOIN LATERAL topic.partition_upper(pg_get_expr(k.relpartbound, k.oid)) b(upper)
    GROUP BY c.schema_name, c.topic;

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
            UPDATE topic.topic_config t SET retention_held = NULL
            WHERE t.schema_name = c.schema_name AND t.topic = c.topic AND t.retention_held IS NOT NULL;
            RETURN NULL;
        END IF;
        since := topic.partition_upper(c.detaching_bound) + c.retention_interval;
        -- Only while the partition is attached: a dead letter is read from the topic.
        PERFORM topic.share_give_up(c.schema_name, c.topic, c.detaching, since);
        IF topic.share_hold(c.schema_name, c.topic, c.detaching, since) THEN
            RETURN NULL;
        END IF;
        UPDATE topic.topic_config t
        SET detaching = c.detaching, detaching_name = c.detaching::text, detaching_bound = c.detaching_bound
        WHERE t.schema_name = c.schema_name AND t.topic = c.topic;
        c.detaching_name := c.detaching::text;
    END IF;

    SELECT h.inhdetachpending INTO pending FROM pg_inherits h WHERE h.inhrelid = c.detaching AND h.inhparent = parent;
    IF FOUND THEN
        RAISE LOG 'topic: retention detaches % from %', c.detaching, parent;
        RETURN format('ALTER TABLE %s DETACH PARTITION %s %s', parent, c.detaching,
                      CASE WHEN pending THEN 'FINALIZE' ELSE 'CONCURRENTLY' END);
    END IF;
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
        EXECUTE format('ALTER TABLE %s ATTACH PARTITION %s %s', parent, c.detaching, c.detaching_bound);
        UPDATE topic.topic_config t SET detaching = NULL, retention_hold_until = clock_timestamp() + c.retention_interval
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
        EXECUTE format('ALTER TABLE %s ATTACH PARTITION %s %s', parent, c.detaching, c.detaching_bound);
        RETURN NULL;
    END IF;
    UPDATE topic.topic_band_position p SET oldest_offset = f.floor
    FROM topic.retention_floor(c.schema_name, c.topic) f
    WHERE p.schema_name = c.schema_name AND p.topic = c.topic AND p.band = f.band;
    RAISE LOG 'topic: retention drops %', c.detaching;
    EXECUTE format('DROP TABLE %s', c.detaching);
    UPDATE topic.topic_config t SET detaching = NULL
    WHERE t.schema_name = c.schema_name AND t.topic = c.topic;
    RETURN NULL;
END
$$;

-- Why a publish to the topic is refused now, or NULL: the stamper is behind on it.
CREATE FUNCTION topic.floor_error(c topic.topic_config) RETURNS text
LANGUAGE sql VOLATILE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT CASE
        WHEN c.backlog_age > c.max_backlog_age THEN
            format('topic: %s.%s backlog_age %s is above max_backlog_age %s',
                   c.schema_name, c.topic, c.backlog_age, c.max_backlog_age)
        WHEN clock_timestamp() - c.stamped_at > c.max_backlog_age THEN
            format('topic: the stamper has not run on %s.%s since %s, which is longer than max_backlog_age %s',
                   c.schema_name, c.topic, c.stamped_at, c.max_backlog_age)
    END
$$;

CREATE OR REPLACE FUNCTION topic.publish_floor() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    c topic.topic_config;
    refusal text;
BEGIN
    SELECT * INTO c FROM topic.topic_config t
    WHERE t.schema_name = TG_TABLE_SCHEMA AND t.topic = TG_TABLE_NAME;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic: %.% has no topic_config row', TG_TABLE_SCHEMA, TG_TABLE_NAME;
    END IF;
    refusal := topic.floor_error(c);
    IF refusal IS NOT NULL THEN
        RAISE EXCEPTION '%', refusal;
    END IF;
    PERFORM topic.raise_synchronous_commit(c.min_durability);
    RETURN NULL;
END
$$;

-- A delayed publish is refused and commits as an immediate one does.
CREATE FUNCTION topic.scheduled_floor() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    c topic.topic_config;
    refusal text;
BEGIN
    SELECT * INTO c FROM topic.topic_config t WHERE t.schema_name = NEW.schema_name AND t.topic = NEW.topic;
    refusal := topic.floor_error(c);
    IF refusal IS NOT NULL THEN
        RAISE EXCEPTION '%', refusal;
    END IF;
    PERFORM topic.raise_synchronous_commit(c.min_durability);
    RETURN NEW;
END
$$;

-- Publishes these rows of topic.scheduled in not_before order. Each run of one publisher is one
-- insert, made as that publisher.
CREATE FUNCTION topic.scheduled_publish(s text, t text, ids bigint[]) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    run record;
BEGIN
    FOR run IN
        SELECT y.published_by, array_agg(y.band ORDER BY y.n) AS bands, array_agg(y.key::text ORDER BY y.n) AS keys,
               array_agg(y.value ORDER BY y.n) AS payloads, array_agg(y.headers ORDER BY y.n) AS headers
        FROM (SELECT z.*, z.n - row_number() OVER (PARTITION BY z.published_by ORDER BY z.n) AS run_of
              FROM (SELECT x.*, row_number() OVER (ORDER BY x.not_before, x.id) AS n
                    FROM topic.scheduled x WHERE x.id = ANY (ids)) z) y
        GROUP BY y.published_by, y.run_of ORDER BY min(y.n)
    LOOP
        PERFORM topic.scheduled_insert(s, t, run.published_by, run.bands, run.keys, run.payloads, run.headers);
    END LOOP;
END
$$;

-- Publishes one row, or keeps it in topic.scheduled_failed with the error. An error that can pass by
-- itself is raised, so the row stays scheduled.
CREATE FUNCTION topic.scheduled_publish_or_fail(s text, t text, scheduled_id bigint) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    PERFORM topic.scheduled_publish(s, t, ARRAY[scheduled_id]);
EXCEPTION WHEN OTHERS THEN
    -- Serialization, deadlock, disk full, out of memory, too many connections, lock not available,
    -- server shutdown and I/O errors, or no partition to write to.
    IF SQLSTATE IN ('40001', '40P01', '53100', '53200', '53300', '55P03', '57P01', '57P02', '57P03', '58030')
       OR NOT EXISTS (SELECT FROM topic.partition_headroom h
                      WHERE h.schema_name = s AND h.topic = t AND h.headroom > interval '0')
       OR (SELECT topic.floor_error(c) FROM topic.topic_config c WHERE c.schema_name = s AND c.topic = t) IS NOT NULL
    THEN
        RAISE;
    END IF;
    INSERT INTO topic.scheduled_failed
        (id, schema_name, topic, band, key, value, headers, not_before, published_by, error)
    SELECT x.id, x.schema_name, x.topic, x.band, x.key, x.value, x.headers, x.not_before, x.published_by, SQLERRM
    FROM topic.scheduled x WHERE x.id = scheduled_id;
END
$$;

-- Moves up to max_rows due delayed publishes of one topic, and returns how many left topic.scheduled.
-- It moves none while a publish to the topic would be refused.
CREATE FUNCTION topic.move_scheduled(schema_name text, topic text, max_rows int DEFAULT 1000) RETURNS int
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET row_security = on
AS $$
DECLARE
    c topic.topic_config;
    ids bigint[];
BEGIN
    SELECT * INTO c FROM topic.topic_config x
    WHERE x.schema_name = move_scheduled.schema_name AND x.topic = move_scheduled.topic;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic.move_scheduled: topic %.% does not exist', move_scheduled.schema_name, move_scheduled.topic;
    END IF;
    IF topic.floor_error(c) IS NOT NULL THEN
        RETURN 0;
    END IF;
    SELECT array_agg(d.id) INTO ids FROM (
        SELECT x.id FROM topic.scheduled x
        WHERE x.schema_name = c.schema_name AND x.topic = c.topic AND x.not_before <= now()
        ORDER BY x.not_before, x.id LIMIT max_rows FOR UPDATE SKIP LOCKED) d;
    IF ids IS NULL THEN
        RETURN 0;
    END IF;
    -- One subtransaction for the whole batch. Only a batch with a bad row is taken apart.
    BEGIN
        PERFORM topic.scheduled_publish(c.schema_name, c.topic, ids);
    EXCEPTION WHEN OTHERS THEN
        PERFORM topic.scheduled_publish_or_fail(c.schema_name, c.topic, u.id) FROM unnest(ids) u(id);
    END;
    DELETE FROM topic.scheduled x WHERE x.id = ANY (ids);
    RETURN cardinality(ids);
END
$$;

-- Cancels a delayed publish, or discards a failed one. For its publisher and the owner of the topic.
CREATE FUNCTION topic.cancel_scheduled(scheduled_id bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    found_row record;
BEGIN
    SELECT x.schema_name, x.topic, x.published_by INTO found_row FROM (
        SELECT a.id, a.schema_name, a.topic, a.published_by FROM topic.scheduled a WHERE a.id = scheduled_id
        UNION ALL
        SELECT b.id, b.schema_name, b.topic, b.published_by FROM topic.scheduled_failed b WHERE b.id = scheduled_id) x
    LIMIT 1;
    IF NOT FOUND OR NOT (
        coalesce(pg_has_role(topic.caller(), to_regrole(quote_ident(found_row.published_by)), 'USAGE'), false)
        OR topic.has_topic_owner(topic.caller(), found_row.schema_name, found_row.topic)) THEN
        RETURN false;
    END IF;
    DELETE FROM topic.scheduled a WHERE a.id = scheduled_id;
    IF FOUND THEN
        RETURN true;
    END IF;
    DELETE FROM topic.scheduled_failed b WHERE b.id = scheduled_id;
    RETURN FOUND;
END
$$;

CREATE TRIGGER scheduled_floor BEFORE INSERT ON topic.scheduled FOR EACH ROW
    EXECUTE FUNCTION topic.scheduled_floor();

CREATE FUNCTION topic.create_share_group(
    group_name text,
    lock_duration interval DEFAULT '30 seconds',
    delivery_limit int DEFAULT 5,
    backoff interval DEFAULT '10 seconds',
    max_hold interval DEFAULT '7 days'
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF coalesce(create_share_group.group_name, '') !~ '^[^[:cntrl:]]+$'
       OR starts_with(create_share_group.group_name, '__pg_topics_sync:') THEN
        RAISE EXCEPTION 'topic.create_share_group: % is not a valid group name', create_share_group.group_name
            USING ERRCODE = '22023';
    END IF;
    INSERT INTO topic.share_groups (group_name, owner_role, lock_duration, delivery_limit, backoff, max_hold)
    VALUES (create_share_group.group_name, topic.caller(), create_share_group.lock_duration,
            create_share_group.delivery_limit, create_share_group.backoff, create_share_group.max_hold);
END
$$;

-- The group that the name means among the candidates: the one with that qualified name, or else the
-- one with that bare name. NULL when there is none.
CREATE FUNCTION topic.share_group_pick(wanted text, candidates topic.share_groups[]) RETURNS topic.share_groups
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    found topic.share_groups[];
BEGIN
    SELECT array_agg(c) INTO found FROM unnest(candidates) c
    WHERE topic.share_group_name(c.owner_role, c.group_name) = wanted;
    IF found IS NULL THEN
        SELECT array_agg(c) INTO found FROM unnest(candidates) c WHERE c.group_name = wanted;
    END IF;
    IF cardinality(found) > 1 THEN
        RAISE EXCEPTION 'topic: % names more than one share group, use one of: %', wanted,
            (SELECT string_agg(topic.share_group_name(c.owner_role, c.group_name), ', '
                               ORDER BY topic.share_group_name(c.owner_role, c.group_name) COLLATE "C")
             FROM unnest(found) c)
            USING ERRCODE = '42P08';
    END IF;
    RETURN found[1];
END
$$;

-- The share group that the name means among those whose owner the caller is a member of.
CREATE FUNCTION topic.owned_share_group(group_name text) RETURNS topic.share_groups
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    g topic.share_groups := topic.share_group_pick(owned_share_group.group_name, ARRAY(
        SELECT x FROM topic.share_groups x WHERE topic.caller_is_member(x.owner_role)));
BEGIN
    IF g.owner_role IS NOT NULL THEN
        RETURN g;
    END IF;
    IF EXISTS (SELECT FROM topic.share_groups x
               WHERE x.group_name = owned_share_group.group_name
                  OR topic.share_group_name(x.owner_role, x.group_name) = owned_share_group.group_name) THEN
        RAISE EXCEPTION 'topic: GROUP_AUTHORIZATION_FAILED: role % is not a member of the owner of share group %',
            topic.caller(), owned_share_group.group_name USING ERRCODE = '42501';
    END IF;
    RAISE EXCEPTION 'topic: share group % does not exist', owned_share_group.group_name USING ERRCODE = '42704';
END
$$;

-- Removes the group with its state and its dead letters on every topic.
CREATE FUNCTION topic.drop_share_group(group_name text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    DELETE FROM topic.share_groups g USING topic.owned_share_group($1) o
    WHERE g.owner_role = o.owner_role AND g.group_name = o.group_name
$$;

-- Removes the group's state on one topic, so it no longer holds retention there. Dead letters stay.
-- The next share_acquire on the topic binds the group again, at the oldest record.
CREATE FUNCTION topic.unbind_share_group(topic text, group_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(unbind_share_group.topic, '.', 1);
    t text := substr(unbind_share_group.topic, length(s) + 2);
    g topic.share_groups := topic.owned_share_group(unbind_share_group.group_name);
BEGIN
    DELETE FROM topic.share_positions p
    WHERE p.schema_name = s AND p.topic = t AND p.owner_role = g.owner_role AND p.group_name = g.group_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic.unbind_share_group: share group % is not bound to topic %',
            unbind_share_group.group_name, unbind_share_group.topic USING ERRCODE = '42704';
    END IF;
END
$$;

CREATE FUNCTION topic.set_share_max_in_flight(group_name text, max_in_flight int) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.share_groups g SET max_in_flight = $2
    FROM topic.owned_share_group($1) o WHERE g.owner_role = o.owner_role AND g.group_name = o.group_name
$$;

-- NULL sets no limit of the group's own. The max_share_hold of each topic applies too.
CREATE FUNCTION topic.set_share_max_hold(group_name text, max_hold interval) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.share_groups g SET max_hold = $2
    FROM topic.owned_share_group($1) o WHERE g.owner_role = o.owner_role AND g.group_name = o.group_name
$$;

-- The longest that any share group holds retention on the topic, the groups of the topic owner too.
-- NULL sets no limit. Only the topic owner sets it.
CREATE FUNCTION topic.set_share_hold_limit(topic text, max_share_hold interval) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.topic_config c SET max_share_hold = $2
    FROM topic.owned_topic($1) q WHERE c.schema_name = q.schema_name AND c.topic = q.topic_name
$$;

-- The group, when the caller may consume the topic, is a member of the group's owner, and that owner
-- may consume the topic too. The topic owner gives the last with grant_consume and takes it back by
-- revoking it.
CREATE FUNCTION topic.share_access(topic text, group_name text) RETURNS topic.share_groups
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_access.topic, '.', 1);
    t text := substr(share_access.topic, length(s) + 2);
    g topic.share_groups;
BEGIN
    IF NOT EXISTS (SELECT FROM topic.topic_config c WHERE c.schema_name = s AND c.topic = t)
       OR NOT topic.may_consume(topic.caller(), s, t) THEN
        RAISE EXCEPTION 'topic: role % may not consume topic %', topic.caller(), share_access.topic
            USING ERRCODE = '42501';
    END IF;
    g := topic.owned_share_group(share_access.group_name);
    IF NOT topic.may_consume(g.owner_role, s, t) THEN
        RAISE EXCEPTION 'topic: role %, the owner of share group %, may not consume topic %',
            g.owner_role, g.group_name, share_access.topic USING ERRCODE = '42501';
    END IF;
    RETURN g;
END
$$;

CREATE FUNCTION topic.share_archive(s text, t text, g topic.share_groups, b smallint, o bigint, deliveries int,
                                    reason text) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    PERFORM topic.share_bury(s, t, g.owner_role, g.group_name, b, ARRAY[o], ARRAY[deliveries], reason);
    DELETE FROM topic.share_records r
    WHERE r.schema_name = s AND r.topic = t AND r.owner_role = g.owner_role AND r.group_name = g.group_name
      AND r.band = b AND r.log_offset = o;
END
$$;

-- Gives a delivery back: available again after the wait, or dead once it used its delivery limit.
CREATE FUNCTION topic.share_return(s text, t text, g topic.share_groups, b smallint, o bigint,
                                   deliveries int, wait interval) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF deliveries >= g.delivery_limit THEN
        PERFORM topic.share_archive(s, t, g, b, o, deliveries, 'delivery limit reached');
        RETURN;
    END IF;
    UPDATE topic.share_records r
    SET state = 'available', member_id = NULL, lock_until = NULL,
        available_at = CASE WHEN wait > interval '0' THEN clock_timestamp() + wait ELSE now() END
    WHERE r.schema_name = s AND r.topic = t AND r.owner_role = g.owner_role AND r.group_name = g.group_name
      AND r.band = b AND r.log_offset = o;
END
$$;

-- The first call of a group on a topic binds it there, at the oldest record the topic still has.
-- False while another member's transaction is binding it, so a claim never waits for that one.
CREATE FUNCTION topic.share_bind(s text, t text, g topic.share_groups) RETURNS boolean
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF (SELECT count(*) FROM topic.share_positions x
        WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name)
       = topic.band_count(s, t) THEN
        RETURN true;
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtext('pg_topics.share_positions'),
                                     hashtext(s || '.' || t || '/' || topic.share_group_name(g.owner_role, g.group_name))) THEN
        RETURN false;
    END IF;
    INSERT INTO topic.share_positions (schema_name, topic, owner_role, group_name, band, start_offset, end_offset)
    SELECT q.schema_name, q.topic, g.owner_role, g.group_name, q.band, q.oldest_offset, q.oldest_offset
    FROM topic.topic_band_position q WHERE q.schema_name = s AND q.topic = t
    ON CONFLICT DO NOTHING;
    RETURN true;
END
$$;

-- Gives back the deliveries whose lock ran out.
CREATE FUNCTION topic.share_expire(s text, t text, g topic.share_groups) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    r record;
BEGIN
    FOR r IN SELECT x.band, x.log_offset, x.delivery_count FROM topic.share_records x
             WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
               AND x.state = 'acquired' AND x.lock_until <= now()
             ORDER BY x.band, x.log_offset FOR UPDATE SKIP LOCKED LOOP
        PERFORM topic.share_return(s, t, g, r.band, r.log_offset, r.delivery_count, interval '0');
    END LOOP;
END
$$;

-- Takes records of the window that were given back and are ready again.
CREATE FUNCTION topic.share_retake(s text, t text, g topic.share_groups, member text, max_records int)
RETURNS TABLE (band smallint, log_offset bigint, delivery_count int, lock_until timestamptz)
LANGUAGE sql SET search_path = pg_catalog, pg_temp
AS $$
    WITH picked AS MATERIALIZED (
        SELECT x.band, x.log_offset FROM topic.share_records x
        WHERE x.schema_name = $1 AND x.topic = $2 AND x.owner_role = ($3).owner_role
          AND x.group_name = ($3).group_name AND x.state = 'available' AND x.available_at <= now()
        ORDER BY x.available_at, x.log_offset LIMIT $5 FOR UPDATE SKIP LOCKED)
    UPDATE topic.share_records x
    SET state = 'acquired', delivery_count = x.delivery_count + 1, member_id = $4,
        lock_until = clock_timestamp() + ($3).lock_duration
    FROM picked k
    WHERE x.schema_name = $1 AND x.topic = $2 AND x.owner_role = ($3).owner_role
      AND x.group_name = ($3).group_name AND x.band = k.band AND x.log_offset = k.log_offset
    RETURNING x.band, x.log_offset, x.delivery_count, x.lock_until
$$;

-- Widens the window of one band. Only this moves end_offset for a member, and it moves start_offset up
-- to the oldest unfinished record in the same update, so an acknowledgement locks no position.
CREATE FUNCTION topic.share_widen_band(s text, t text, g topic.share_groups, member text, b smallint,
                                       next_offset bigint, oldest_offset bigint, wanted int)
RETURNS TABLE (band smallint, log_offset bigint, delivery_count int, lock_until timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    p topic.share_positions;
    first_offset bigint;
    n bigint;
BEGIN
    SELECT * INTO p FROM topic.share_positions x
    WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
      AND x.band = b
    FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    first_offset := greatest(p.end_offset, share_widen_band.oldest_offset);
    SELECT least(g.max_in_flight - count(*), wanted, share_widen_band.next_offset - first_offset) INTO n
    FROM topic.share_records x
    WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
      AND x.band = b;
    IF n <= 0 THEN
        RETURN;
    END IF;
    RETURN QUERY
    INSERT INTO topic.share_records AS x
        (schema_name, topic, owner_role, group_name, band, log_offset, state, delivery_count, member_id, lock_until)
    SELECT s, t, g.owner_role, g.group_name, b, o, 'acquired', 1, member, clock_timestamp() + g.lock_duration
    FROM generate_series(first_offset, first_offset + n - 1) o
    RETURNING x.band, x.log_offset, x.delivery_count, x.lock_until;
    UPDATE topic.share_positions x
    SET end_offset = first_offset + n,
        start_offset = (SELECT min(r.log_offset) FROM topic.share_records r
                        WHERE r.schema_name = s AND r.topic = t AND r.owner_role = g.owner_role
                          AND r.group_name = g.group_name AND r.band = b)
    WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
      AND x.band = b;
END
$$;

-- Widens the window over new records. The bands come in random order, so a busy band does not starve
-- the others. A band with nothing new or no room is passed over without a lock: a lock is held until
-- the caller commits, and would keep other members off the records that arrive meanwhile.
CREATE FUNCTION topic.share_widen(s text, t text, g topic.share_groups, member text, max_records int)
RETURNS TABLE (band smallint, log_offset bigint, delivery_count int, lock_until timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    b record;
    wanted int := max_records;
    n int;
BEGIN
    FOR b IN SELECT q.band, q.next_offset, q.oldest_offset FROM topic.topic_band_position q
             JOIN topic.share_positions x
               ON x.schema_name = q.schema_name AND x.topic = q.topic AND x.owner_role = g.owner_role
              AND x.group_name = g.group_name AND x.band = q.band
             WHERE q.schema_name = s AND q.topic = t AND greatest(x.end_offset, q.oldest_offset) < q.next_offset
             ORDER BY random() LOOP
        EXIT WHEN wanted <= 0;
        CONTINUE WHEN (SELECT count(*) FROM topic.share_records r
            WHERE r.schema_name = s AND r.topic = t AND r.owner_role = g.owner_role
              AND r.group_name = g.group_name AND r.band = b.band) >= g.max_in_flight;
        RETURN QUERY SELECT * FROM topic.share_widen_band(s, t, g, member, b.band, b.next_offset, b.oldest_offset, wanted);
        GET DIAGNOSTICS n = ROW_COUNT;
        wanted := wanted - n;
    END LOOP;
END
$$;

-- Takes records for a member and locks them. share_acquire calls it and reads the payloads as the
-- caller, so no tenant table is read with the rights of the extension owner.
CREATE FUNCTION topic.share_claim(topic text, group_name text, member_id text, max_records int)
RETURNS TABLE (band smallint, log_offset bigint, delivery_count int, lock_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp ROWS 10
AS $$
DECLARE
    s text := split_part(share_claim.topic, '.', 1);
    t text := substr(share_claim.topic, length(s) + 2);
    g topic.share_groups := topic.share_access(share_claim.topic, share_claim.group_name);
    taken int;
BEGIN
    IF coalesce(share_claim.member_id, '') = '' OR coalesce(share_claim.max_records, -1) < 0 THEN
        RAISE EXCEPTION 'topic.share_acquire: member_id must not be empty, and max_records must be 0 or more'
            USING ERRCODE = '22023';
    END IF;
    IF NOT topic.share_bind(s, t, g) THEN
        RETURN;
    END IF;
    PERFORM topic.share_expire(s, t, g);
    RETURN QUERY SELECT * FROM topic.share_retake(s, t, g, share_claim.member_id, share_claim.max_records);
    GET DIAGNOSTICS taken = ROW_COUNT;
    RETURN QUERY SELECT * FROM topic.share_widen(s, t, g, share_claim.member_id, share_claim.max_records - taken);
END
$$;

-- Makes dead letters of the records, among those a member holds and could not read, whose row is no
-- longer in the queue table. A record stays held while retention detaches a partition, because its row
-- is out of sight then and may come back. The key share lock on the bands stops retention from
-- attaching or dropping a partition between the two reads.
CREATE FUNCTION topic.share_bury_missing(s text, t text, g topic.share_groups, member text, bands smallint[],
                                         offsets bigint[]) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    locked int;
    gone_bands smallint[];
    gone_offsets bigint[];
BEGIN
    PERFORM FROM topic.topic_band_position p WHERE p.schema_name = s AND p.topic = t FOR KEY SHARE SKIP LOCKED;
    GET DIAGNOSTICS locked = ROW_COUNT;
    IF locked < topic.band_count(s, t) THEN
        RETURN;
    END IF;
    SELECT array_agg(m.band), array_agg(m.log_offset) INTO gone_bands, gone_offsets
    FROM topic.share_missing(s, t, bands, offsets) m;
    IF gone_offsets IS NULL OR EXISTS (SELECT FROM topic.topic_config c
            WHERE c.schema_name = s AND c.topic = t AND c.detaching IS NOT NULL) THEN
        RETURN;
    END IF;
    PERFORM topic.share_bury_taken(s, t, g, member, u.band, array_agg(u.log_offset))
    FROM unnest(gone_bands, gone_offsets) u(band, log_offset) GROUP BY u.band;
END
$$;

-- Moves records of one band that a member holds to share_dead. The delivery that found the row gone
-- is not counted: the member never had the job.
CREATE FUNCTION topic.share_bury_taken(s text, t text, g topic.share_groups, member text, b smallint,
                                       gone bigint[]) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    offsets bigint[];
    counts int[];
BEGIN
    WITH taken AS (
        DELETE FROM topic.share_records x
        WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
          AND x.band = b AND x.log_offset = ANY (gone) AND x.state = 'acquired' AND x.member_id = member
        RETURNING x.log_offset, x.delivery_count - 1 AS deliveries)
    SELECT array_agg(k.log_offset ORDER BY k.log_offset), array_agg(k.deliveries ORDER BY k.log_offset)
    INTO offsets, counts FROM taken k;
    IF offsets IS NOT NULL THEN
        PERFORM topic.share_bury(s, t, g.owner_role, g.group_name, b, offsets, counts, 'missing');
    END IF;
END
$$;

-- Takes back records that a member claimed and whose payload it cannot read. One whose row is gone
-- becomes a dead letter. One that row level security hides is given back without counting the delivery.
CREATE FUNCTION topic.share_hand_back(topic text, group_name text, member_id text, bands smallint[], offsets bigint[])
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_hand_back.topic, '.', 1);
    t text := substr(share_hand_back.topic, length(s) + 2);
    g topic.share_groups := topic.share_access(share_hand_back.topic, share_hand_back.group_name);
BEGIN
    PERFORM topic.share_bury_missing(s, t, g, share_hand_back.member_id, share_hand_back.bands, share_hand_back.offsets);
    UPDATE topic.share_records x
    SET state = 'available', member_id = NULL, lock_until = NULL, delivery_count = x.delivery_count - 1,
        available_at = now() + greatest(g.backoff, interval '1 second')
    FROM unnest(share_hand_back.bands, share_hand_back.offsets) u(band, log_offset)
    WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
      AND x.band = u.band AND x.log_offset = u.log_offset AND x.state = 'acquired'
      AND x.member_id = share_hand_back.member_id;
END
$$;

CREATE FUNCTION topic.share_acquire(topic text, group_name text, member_id text, max_records int DEFAULT 10)
RETURNS TABLE (band int, log_offset bigint, delivery_count int, key text, value jsonb, headers jsonb,
               published_at timestamptz, lock_until timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_acquire.topic, '.', 1);
    t text := substr(share_acquire.topic, length(s) + 2);
    bands smallint[];
    offsets bigint[];
    counts int[];
    locks timestamptz[];
    r record;
    unread_bands smallint[] := '{}';
    unread_offsets bigint[] := '{}';
BEGIN
    SELECT array_agg(c.band), array_agg(c.log_offset), array_agg(c.delivery_count), array_agg(c.lock_until)
    INTO bands, offsets, counts, locks
    FROM topic.share_claim(share_acquire.topic, share_acquire.group_name, share_acquire.member_id,
                           share_acquire.max_records) c;
    IF offsets IS NULL THEN
        RETURN;
    END IF;
    -- A statement of its own: its snapshot sees every record that the claim saw.
    FOR r IN EXECUTE format(
        'SELECT c.band, c.log_offset, c.delivery_count, q.found, q.key, q.value, q.headers, q.published_at, c.lock_until
         FROM unnest($1, $2, $3, $4) c(band, log_offset, delivery_count, lock_until)
         LEFT JOIN LATERAL (SELECT true AS found, r.key::text AS key, r.value, r.headers, r.published_at FROM %I.%I r
                            WHERE r.band = c.band AND r.log_offset = c.log_offset LIMIT 1) q ON true
         ORDER BY c.band, c.log_offset', s, t)
        USING bands, offsets, counts, locks
    LOOP
        IF r.found IS NULL THEN
            unread_bands := unread_bands || r.band;
            unread_offsets := unread_offsets || r.log_offset;
            CONTINUE;
        END IF;
        band := r.band;
        log_offset := r.log_offset;
        delivery_count := r.delivery_count;
        key := r.key;
        value := r.value;
        headers := r.headers;
        published_at := r.published_at;
        lock_until := r.lock_until;
        RETURN NEXT;
    END LOOP;
    IF cardinality(unread_offsets) > 0 THEN
        PERFORM topic.share_hand_back(share_acquire.topic, share_acquire.group_name, share_acquire.member_id,
                                      unread_bands, unread_offsets);
    END IF;
END
$$;

-- The acknowledgements of a share_ack call, checked, in band and offset order.
CREATE FUNCTION topic.share_ack_items(acks jsonb)
RETURNS TABLE (band smallint, log_offset bigint, kind text, wait interval, reason text)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
BEGIN
    IF jsonb_typeof(share_ack_items.acks) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'topic.share_ack: acks must be a JSON array' USING ERRCODE = '22023';
    END IF;
    FOR band, log_offset, kind, wait, reason IN
        SELECT (e.value->>'band')::smallint, (e.value->>'offset')::bigint, e.value->>'kind',
               (e.value->>'after')::interval, e.value->>'reason'
        FROM jsonb_array_elements(share_ack_items.acks) e ORDER BY 1, 2
    LOOP
        IF band IS NULL OR log_offset IS NULL OR wait < interval '0'
           OR coalesce(kind NOT IN ('accept', 'release', 'reject', 'renew'), true) THEN
            RAISE EXCEPTION 'topic.share_ack: each ack needs band, offset and a kind of accept, release, reject or renew, and after must not be negative'
                USING ERRCODE = '22023';
        END IF;
        RETURN NEXT;
    END LOOP;
END
$$;

-- The default wait of a released record: backoff, doubled for each earlier delivery, at most a day, or
-- backoff itself when that is longer.
CREATE FUNCTION topic.share_backoff(backoff interval, deliveries int) RETURNS interval
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT CASE WHEN $1 >= interval '1 day' THEN $1
                ELSE least($1 * (2 ^ least($2 - 1, 16)), interval '1 day') END
$$;

-- Applies one acknowledgement. False when the member does not hold the record.
CREATE FUNCTION topic.share_ack_one(s text, t text, g topic.share_groups, member text, b smallint, o bigint,
                                    kind text, wait interval, reason text) RETURNS boolean
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    deliveries int;
BEGIN
    SELECT x.delivery_count INTO deliveries FROM topic.share_records x
    WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
      AND x.band = b AND x.log_offset = o
      AND x.state = 'acquired' AND x.member_id = member AND x.lock_until > clock_timestamp()
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    IF kind = 'accept' THEN
        DELETE FROM topic.share_records x
        WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
          AND x.band = b AND x.log_offset = o;
    ELSIF kind = 'renew' THEN
        UPDATE topic.share_records x SET lock_until = clock_timestamp() + g.lock_duration
        WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
          AND x.band = b AND x.log_offset = o;
    ELSIF kind = 'reject' THEN
        PERFORM topic.share_archive(s, t, g, b, o, deliveries, coalesce(reason, 'rejected'));
    ELSE
        PERFORM topic.share_return(s, t, g, b, o, deliveries,
                                   coalesce(wait, topic.share_backoff(g.backoff, deliveries)));
    END IF;
    RETURN true;
END
$$;

CREATE FUNCTION topic.share_ack(topic text, group_name text, member_id text, acks jsonb)
RETURNS TABLE (band int, log_offset bigint, kind text, error text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    s text := split_part(share_ack.topic, '.', 1);
    t text := substr(share_ack.topic, length(s) + 2);
    g topic.share_groups := topic.share_access(share_ack.topic, share_ack.group_name);
    a record;
BEGIN
    FOR a IN SELECT * FROM topic.share_ack_items(share_ack.acks) LOOP
        IF NOT topic.share_ack_one(s, t, g, share_ack.member_id, a.band, a.log_offset, a.kind, a.wait, a.reason) THEN
            RETURN QUERY SELECT a.band::int, a.log_offset, a.kind, 'this member does not hold the record'::text;
        END IF;
    END LOOP;
END
$$;

-- Gives back what a member holds on one topic.
CREATE FUNCTION topic.share_release_topic(s text, t text, g topic.share_groups, member text) RETURNS int
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    r record;
    released int := 0;
BEGIN
    FOR r IN SELECT x.band, x.log_offset, x.delivery_count FROM topic.share_records x
             WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
               AND x.member_id = member AND x.state = 'acquired'
             ORDER BY x.band, x.log_offset FOR UPDATE LOOP
        PERFORM topic.share_return(s, t, g, r.band, r.log_offset, r.delivery_count, interval '0');
        released := released + 1;
    END LOOP;
    RETURN released;
END
$$;

-- A worker that shuts down cleanly gives back what it holds, with no backoff. A topic it may no longer
-- use is passed over with a warning, and its records return when their locks run out.
CREATE FUNCTION topic.share_release_member(group_name text, member_id text) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    held topic.share_groups;
    g topic.share_groups;
    q record;
    released int := 0;
BEGIN
    IF NOT EXISTS (SELECT FROM topic.share_groups x
                   WHERE x.group_name = share_release_member.group_name
                      OR topic.share_group_name(x.owner_role, x.group_name) = share_release_member.group_name) THEN
        RETURN 0;
    END IF;
    held := topic.owned_share_group(share_release_member.group_name);
    FOR q IN SELECT DISTINCT x.schema_name, x.topic FROM topic.share_records x
             WHERE x.owner_role = held.owner_role AND x.group_name = held.group_name
               AND x.member_id = share_release_member.member_id AND x.state = 'acquired'
             ORDER BY x.schema_name, x.topic LOOP
        BEGIN
            g := topic.share_access(q.schema_name || '.' || q.topic,
                                    topic.share_group_name(held.owner_role, held.group_name));
        EXCEPTION WHEN insufficient_privilege THEN
            RAISE WARNING 'topic.share_release_member: %', SQLERRM;
            CONTINUE;
        END;
        released := released + topic.share_release_topic(q.schema_name, q.topic, g, share_release_member.member_id);
    END LOOP;
    RETURN released;
END
$$;

-- Removes a dead letter and returns it. Owner of the topic only, for a group of any owner.
CREATE FUNCTION topic.share_dead_take(topic text, group_name text, band int, dead_offset bigint)
RETURNS topic.share_dead
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
    g topic.share_groups;
    d topic.share_dead;
BEGIN
    SELECT * INTO q FROM topic.owned_topic(share_dead_take.topic);
    g := topic.share_group_pick(share_dead_take.group_name, ARRAY(
        SELECT x FROM topic.share_groups x
        WHERE EXISTS (SELECT FROM topic.share_dead y WHERE y.schema_name = q.schema_name AND y.topic = q.topic_name
                        AND y.owner_role = x.owner_role AND y.group_name = x.group_name)));
    DELETE FROM topic.share_dead x
    WHERE x.schema_name = q.schema_name AND x.topic = q.topic_name AND x.owner_role = g.owner_role
      AND x.group_name = g.group_name AND x.band = share_dead_take.band
      AND x.log_offset = share_dead_take.dead_offset
    RETURNING x.* INTO d;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic.share_requeue: group % has no dead record % in band % of topic %',
            share_dead_take.group_name, share_dead_take.dead_offset, share_dead_take.band, share_dead_take.topic
            USING ERRCODE = '42704';
    END IF;
    RETURN d;
END
$$;

-- The insert runs as the caller, so tenant triggers never run with the rights of the extension owner.
CREATE FUNCTION topic.share_requeue(topic text, group_name text, band int, dead_offset bigint) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_requeue.topic, '.', 1);
    t text := substr(share_requeue.topic, length(s) + 2);
    d topic.share_dead := topic.share_dead_take(share_requeue.topic, share_requeue.group_name,
                                                share_requeue.band, share_requeue.dead_offset);
BEGIN
    IF d.published_at IS NULL THEN
        RAISE EXCEPTION 'topic.share_requeue: dead record % of group % has no payload: its row was gone',
            share_requeue.dead_offset, share_requeue.group_name USING ERRCODE = '55000';
    END IF;
    EXECUTE format('INSERT INTO %I.%I (band, key, value, headers) VALUES ($1, $2, $3, $4)', s, t)
        USING d.band, d.key, d.value, d.headers;
END
$$;

-- One row per band a share group reads. A record whose lock has expired counts as available.
CREATE VIEW topic.share_backlog AS
    SELECT p.schema_name, p.topic, p.owner_role, p.group_name, p.band,
           -- Records below oldest_offset are gone, whether or not the group finished them.
           greatest(b.next_offset - greatest(p.end_offset, b.oldest_offset), 0)
               + count(*) FILTER (WHERE r.state = 'available' OR r.state = 'acquired' AND r.lock_until <= now())
               AS available,
           count(*) FILTER (WHERE r.state = 'acquired' AND r.lock_until > now()) AS acquired,
           least(min(r.log_offset) FILTER (WHERE r.state = 'available' OR r.state = 'acquired' AND r.lock_until <= now()),
                 CASE WHEN p.end_offset < b.next_offset THEN p.end_offset END) AS oldest_available_offset
    FROM topic.share_positions p
    JOIN topic.topic_band_position b
      ON b.schema_name = p.schema_name AND b.topic = p.topic AND b.band = p.band
    LEFT JOIN topic.share_records r
      ON r.schema_name = p.schema_name AND r.topic = p.topic AND r.owner_role = p.owner_role
     AND r.group_name = p.group_name AND r.band = p.band
    GROUP BY p.schema_name, p.topic, p.owner_role, p.group_name, p.band, p.end_offset, b.next_offset,
             b.oldest_offset;

CREATE FUNCTION topic.share_lag_counts(topic text, group_name text,
    OUT available bigint, OUT acquired bigint, OUT delayed bigint, OUT dead bigint,
    OUT bands smallint[], OUT offsets bigint[])
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_lag_counts.topic, '.', 1);
    t text := substr(share_lag_counts.topic, length(s) + 2);
    g topic.share_groups := topic.share_access(share_lag_counts.topic, share_lag_counts.group_name);
BEGIN
    -- A band the group has not read yet counts every record the topic still has.
    SELECT coalesce(sum(coalesce(v.available, b.next_offset - b.oldest_offset)), 0),
           coalesce(sum(v.acquired), 0),
           array_agg(b.band ORDER BY b.band),
           array_agg(CASE WHEN v.band IS NOT NULL THEN v.oldest_available_offset
                          WHEN b.next_offset > b.oldest_offset THEN b.oldest_offset END ORDER BY b.band)
    INTO available, acquired, bands, offsets
    FROM topic.topic_band_position b
    LEFT JOIN topic.share_backlog v
      ON v.schema_name = b.schema_name AND v.topic = b.topic AND v.band = b.band
     AND v.owner_role = g.owner_role AND v.group_name = g.group_name
    WHERE b.schema_name = s AND b.topic = t;
    delayed := (SELECT count(*) FROM topic.scheduled x WHERE x.schema_name = s AND x.topic = t);
    dead := (SELECT count(*) FROM topic.share_dead x
             WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name);
END
$$;

CREATE FUNCTION topic.share_lag(topic text, group_name text)
RETURNS TABLE (available bigint, acquired bigint, delayed bigint, dead bigint, oldest_available_age interval)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_lag.topic, '.', 1);
    t text := substr(share_lag.topic, length(s) + 2);
    c record;
BEGIN
    SELECT * INTO c FROM topic.share_lag_counts(share_lag.topic, share_lag.group_name);
    available := c.available;
    acquired := c.acquired;
    delayed := c.delayed;
    dead := c.dead;
    EXECUTE format(
        'SELECT clock_timestamp() - min(r.published_at) FROM unnest($1, $2) u(band, log_offset)
         CROSS JOIN LATERAL (SELECT q.published_at FROM %I.%I q
                             WHERE q.band = u.band AND q.log_offset = u.log_offset LIMIT 1) r', s, t)
        INTO oldest_available_age USING c.bands, c.offsets;
    RETURN NEXT;
END
$$;

-- Takes up to 10,000 records of one window, up to an offset, out of it.
CREATE FUNCTION topic.share_take_window(s text, t text, g topic.share_groups, b smallint, highest bigint,
                                        OUT offsets bigint[], OUT counts int[])
LANGUAGE sql SET search_path = pg_catalog, pg_temp
AS $$
    WITH picked AS MATERIALIZED (
        SELECT r.log_offset FROM topic.share_records r
        WHERE r.schema_name = $1 AND r.topic = $2 AND r.owner_role = ($3).owner_role
          AND r.group_name = ($3).group_name AND r.band = $4 AND r.log_offset <= $5
        ORDER BY r.log_offset LIMIT 10000 FOR UPDATE SKIP LOCKED),
    gone AS (
        DELETE FROM topic.share_records r USING picked k
        WHERE r.schema_name = $1 AND r.topic = $2 AND r.owner_role = ($3).owner_role
          AND r.group_name = ($3).group_name AND r.band = $4 AND r.log_offset = k.log_offset
        RETURNING r.log_offset, r.delivery_count)
    SELECT coalesce(array_agg(log_offset ORDER BY log_offset), '{}'),
           coalesce(array_agg(delivery_count ORDER BY log_offset), '{}')
    FROM gone
$$;

-- Records the new end of a window, with its start at the oldest unfinished record.
CREATE FUNCTION topic.share_move_window(s text, t text, g topic.share_groups, b smallint, new_end bigint)
RETURNS void
LANGUAGE sql SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.share_positions x
    SET end_offset = $5,
        start_offset = coalesce((SELECT min(r.log_offset) FROM topic.share_records r
                                 WHERE r.schema_name = $1 AND r.topic = $2 AND r.owner_role = ($3).owner_role
                                   AND r.group_name = ($3).group_name AND r.band = $4), $5)
    WHERE x.schema_name = $1 AND x.topic = $2 AND x.owner_role = ($3).owner_role
      AND x.group_name = ($3).group_name AND x.band = $4
$$;

-- Moves the unfinished records of one band, up to the highest offset of a partition, to share_dead.
-- One call moves at most 10,000: those of the window first, then records not yet taken.
CREATE FUNCTION topic.share_give_up_band(s text, t text, g topic.share_groups, b smallint, highest bigint)
RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    p topic.share_positions;
    offsets bigint[];
    counts int[];
    first_offset bigint;
    last_offset bigint;
BEGIN
    SELECT * INTO p FROM topic.share_positions x
    WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
      AND x.band = b
    FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    SELECT w.offsets, w.counts INTO offsets, counts FROM topic.share_take_window(s, t, g, b, highest) w;
    SELECT greatest(p.end_offset, q.oldest_offset) INTO first_offset FROM topic.topic_band_position q
    WHERE q.schema_name = s AND q.topic = t AND q.band = b;
    last_offset := least(highest, first_offset + 9999 - cardinality(offsets));
    IF last_offset >= first_offset THEN
        offsets := offsets || ARRAY(SELECT generate_series(first_offset, last_offset));
        counts := counts || array_fill(0, ARRAY[(last_offset - first_offset + 1)::int]);
        p.end_offset := last_offset + 1;
    END IF;
    IF cardinality(offsets) > 0 THEN
        PERFORM topic.share_bury(s, t, g.owner_role, g.group_name, b, offsets, counts, 'retention');
        RAISE WARNING 'topic: retention moved % unfinished records of band % of %.% to share_dead, after the share hold',
            cardinality(offsets), b, s, t;
    END IF;
    PERFORM topic.share_move_window(s, t, g, b, p.end_offset);
END
$$;

-- The hold that applies to a group on a topic: the lower of the group's max_hold and the topic's
-- max_share_hold. least ignores a NULL, so a NULL on one side sets no limit from that side.
CREATE FUNCTION topic.share_max_hold(s text, t text, group_max_hold interval) RETURNS interval
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT least($3, c.max_share_hold) FROM topic.topic_config c WHERE c.schema_name = $1 AND c.topic = $2
$$;

-- Retention wins over a group that has held a partition for longer than share_max_hold allows.
CREATE FUNCTION topic.share_give_up(s text, t text, held regclass, since timestamptz) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM topic.share_positions p
                   JOIN topic.share_groups g ON g.owner_role = p.owner_role AND g.group_name = p.group_name
                   WHERE p.schema_name = s AND p.topic = t AND since + topic.share_max_hold(s, t, g.max_hold) < now()) THEN
        RETURN;
    END IF;
    PERFORM topic.share_give_up_band(s, t, g, p.band, x.highest)
    FROM topic.partition_highest(s, t, held) x
    JOIN topic.share_positions p ON p.schema_name = s AND p.topic = t AND p.band = x.band
    JOIN topic.share_groups g ON g.owner_role = p.owner_role AND g.group_name = p.group_name
     AND since + topic.share_max_hold(s, t, g.max_hold) < now() AND topic.may_consume(g.owner_role, s, t)
    ORDER BY p.owner_role, p.group_name, p.band;
END
$$;

-- What holds a partition: each group with an unfinished record in it, and whether one of them is past
-- its hold. NULL when no group does. A group whose owner may no longer consume the topic holds
-- nothing.
CREATE FUNCTION topic.share_hold_reason(s text, t text, held regclass, since timestamptz,
                                        OUT why text, OUT overdue boolean)
LANGUAGE sql SET search_path = pg_catalog, pg_temp
AS $$
    -- A group name with other characters is quoted as JSON, so it cannot forge the text around it.
    SELECT string_agg(format('share group %s holds %s unfinished records past retention%s',
                          topic.share_group_name(h.owner_role,
                              CASE WHEN h.group_name ~ '^[A-Za-z0-9_.:-]+$' THEN h.group_name
                                   ELSE to_json(h.group_name)::text END),
                          h.n,
                          ', which go to share_dead after ' || to_char($4 + topic.share_max_hold($1, $2, g.max_hold),
                              'YYYY-MM-DD HH24:MI:SS "UTC"')),
                      '; ' ORDER BY h.owner_role, h.group_name),
           bool_or($4 + topic.share_max_hold($1, $2, g.max_hold) < now())
    FROM (SELECT p.owner_role, p.group_name,
                 sum(greatest(x.highest + 1 - greatest(p.end_offset, b.oldest_offset), 0)
                     + (SELECT count(*) FROM topic.share_records r
                        WHERE r.schema_name = $1 AND r.topic = $2 AND r.owner_role = p.owner_role
                          AND r.group_name = p.group_name AND r.band = p.band AND r.log_offset <= x.highest)) AS n
          FROM topic.partition_highest($1, $2, $3) x
          JOIN topic.share_positions p ON p.schema_name = $1 AND p.topic = $2 AND p.band = x.band
          JOIN topic.topic_band_position b ON b.schema_name = $1 AND b.topic = $2 AND b.band = x.band
          GROUP BY p.owner_role, p.group_name) h
    JOIN topic.share_groups g ON g.owner_role = h.owner_role AND g.group_name = h.group_name
    WHERE h.n > 0 AND topic.may_consume(g.owner_role, $1, $2)
$$;

-- True while a share group has not finished a record in the partition, so retention must keep it.
CREATE FUNCTION topic.share_hold(s text, t text, held regclass, since timestamptz) RETURNS boolean
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    why text;
    overdue boolean;
BEGIN
    IF EXISTS (SELECT FROM topic.share_positions p WHERE p.schema_name = s AND p.topic = t) THEN
        SELECT r.why, r.overdue INTO why, overdue FROM topic.share_hold_reason(s, t, held, since) r;
    END IF;
    IF why IS NULL THEN
        UPDATE topic.topic_config c SET retention_held = NULL
        WHERE c.schema_name = s AND c.topic = t AND c.retention_held IS NOT NULL;
        RETURN false;
    END IF;
    -- A short hold: the partition goes soon after the group finishes its records. A group past its
    -- hold is looked at again at the next tick.
    UPDATE topic.topic_config c
    SET retention_held = why, detaching = NULL,
        retention_hold_until = CASE WHEN overdue THEN NULL
                                    ELSE clock_timestamp() + least(c.retention_interval, interval '1 minute') END
    WHERE c.schema_name = s AND c.topic = t;
    RAISE LOG 'topic: retention keeps %: %', held, why;
    RETURN true;
END
$$;

SELECT pg_catalog.pg_extension_config_dump('topic.share_groups', '');
SELECT pg_catalog.pg_extension_config_dump('topic.share_positions', '');
SELECT pg_catalog.pg_extension_config_dump('topic.share_records', '');
SELECT pg_catalog.pg_extension_config_dump('topic.share_dead', '');
SELECT pg_catalog.pg_extension_config_dump('topic.scheduled', '');
SELECT pg_catalog.pg_extension_config_dump('topic.scheduled_failed', '');
SELECT pg_catalog.pg_extension_config_dump('topic.scheduled_id_seq', '');
GRANT SELECT ON topic.share_groups, topic.share_positions, topic.share_records, topic.share_dead, topic.scheduled,
    topic.scheduled_failed TO PUBLIC;
GRANT INSERT (schema_name, topic, band, key, value, headers, not_before) ON topic.scheduled TO PUBLIC;
GRANT SELECT ON topic.share_backlog TO pg_monitor;
REVOKE EXECUTE ON FUNCTION topic.owned_share_group(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_access(text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_bind(text, text, topic.share_groups) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_expire(text, text, topic.share_groups) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_retake(text, text, topic.share_groups, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_widen_band(text, text, topic.share_groups, text, smallint, bigint, bigint, int)
    FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_widen(text, text, topic.share_groups, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_ack_items(jsonb) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_backoff(interval, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_ack_one(text, text, topic.share_groups, text, smallint, bigint, text, interval, text)
    FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_archive(text, text, topic.share_groups, smallint, bigint, int, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_return(text, text, topic.share_groups, smallint, bigint, int, interval)
    FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_release_topic(text, text, topic.share_groups, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_take_window(text, text, topic.share_groups, smallint, bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_give_up_band(text, text, topic.share_groups, smallint, bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_give_up(text, text, regclass, timestamptz) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_hold_reason(text, text, regclass, timestamptz) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_hold(text, text, regclass, timestamptz) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_max_hold(text, text, interval) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_bury(text, text, text, text, smallint, bigint[], int[], text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_missing(text, text, smallint[], bigint[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_bury_missing(text, text, topic.share_groups, text, smallint[], bigint[])
    FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_bury_taken(text, text, topic.share_groups, text, smallint, bigint[])
    FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_move_window(text, text, topic.share_groups, smallint, bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_group_pick(text, topic.share_groups[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.partition_highest(text, text, oid) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.move_scheduled(text, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.floor_error(topic.topic_config) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.scheduled_publish(text, text, bigint[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.scheduled_publish_or_fail(text, text, bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.scheduled_insert(text, text, text, smallint[], text[], jsonb[], jsonb[]) FROM PUBLIC;

REVOKE EXECUTE ON FUNCTION topic.publish(text, jsonb, text, jsonb, timestamptz), topic.health() FROM PUBLIC;
DO $$
DECLARE
    g record;
BEGIN
    FOR g IN SELECT * FROM pg_catalog.jsonb_to_recordset(
                 nullif(pg_catalog.current_setting('pg_topics.upgrade_acl', true), '')::jsonb)
                 AS a(function text, role name, grantable boolean) LOOP
        EXECUTE pg_catalog.format('GRANT EXECUTE ON FUNCTION %s TO %s%s',
            CASE g.function WHEN 'publish' THEN 'topic.publish(text, jsonb, text, jsonb, timestamptz)'
                            ELSE 'topic.health()' END,
            CASE WHEN g.role IS NULL THEN 'PUBLIC' ELSE pg_catalog.quote_ident(g.role) END,
            CASE WHEN g.grantable THEN ' WITH GRANT OPTION' ELSE '' END);
    END LOOP;
END
$$;
