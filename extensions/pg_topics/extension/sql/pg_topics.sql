DO $$
BEGIN
    IF EXISTS (
        SELECT FROM pg_catalog.pg_namespace n
        WHERE n.nspname = 'topic'
          AND (EXISTS (SELECT FROM pg_catalog.aclexplode(n.nspacl) a
                       WHERE a.grantee <> n.nspowner AND NOT (a.grantee = 0 AND a.privilege_type = 'USAGE'))
               OR NOT EXISTS (SELECT FROM pg_catalog.pg_roles r WHERE r.oid = n.nspowner AND r.rolsuper))
    ) THEN
        RAISE EXCEPTION 'pg_topics: schema topic already exists. A non-superuser owns it, or a grant exists on it.'
            USING HINT = 'Drop schema topic, or give it to a superuser with no grants. Then install pg_topics again.';
    END IF;
END
$$;

CREATE TABLE topic.topic_config (
    schema_name        text     NOT NULL,
    topic              text     NOT NULL,
    band_count         smallint NOT NULL DEFAULT 4 CHECK (band_count BETWEEN 1 AND 1024),
    retention_interval interval NOT NULL,
    min_durability     text     NOT NULL DEFAULT 'durable'
        CHECK (min_durability IN ('relaxed', 'durable', 'replicated')),
    max_backlog_age    interval NOT NULL DEFAULT '60 seconds',
    offset_retention   interval,
    partition_interval interval NOT NULL DEFAULT '1 day'
        CHECK (partition_interval >= interval '1 minute'),
    detaching          regclass,
    detaching_name     text,
    detaching_bound    text,
    retention_hold_until timestamptz,
    sync_table         regclass,
    sync_key           text,
    sync_enabled       boolean  NOT NULL DEFAULT false,
    backlog_age        interval NOT NULL DEFAULT '0',
    stamped_at         timestamptz NOT NULL DEFAULT now(),
    sync_stalled_since timestamptz,
    sync_stalled_band  smallint,
    sync_stalled_at_offset bigint,
    sync_stalled_error text,
    retention_held text,
    -- The longest that a share group holds retention on the topic. NULL sets no limit.
    max_share_hold interval DEFAULT '7 days' CHECK (max_share_hold BETWEEN interval '0' AND interval '100 years'),
    -- Milliseconds that the next detach try waits for a lock. Each failed try doubles it, up to 1 s.
    detaching_timeout_ms integer NOT NULL DEFAULT 100 CHECK (detaching_timeout_ms BETWEEN 100 AND 1000),
    PRIMARY KEY (schema_name, topic),
    CHECK ((sync_table IS NULL) = (sync_key IS NULL)),
    CHECK (NOT sync_enabled OR sync_table IS NOT NULL),
    CHECK (retention_interval > interval '0'),
    CHECK (max_backlog_age >= interval '2 seconds')
) WITH (fillfactor = 50);

CREATE TABLE topic.topic_band_position (
    schema_name   text     NOT NULL,
    topic         text     NOT NULL,
    band          smallint NOT NULL,
    next_offset   bigint   NOT NULL DEFAULT 0,
    oldest_offset bigint   NOT NULL DEFAULT 0,
    stamped_by    text,
    PRIMARY KEY (schema_name, topic, band),
    FOREIGN KEY (schema_name, topic)
        REFERENCES topic.topic_config (schema_name, topic) ON DELETE CASCADE
) WITH (fillfactor = 50);

CREATE TABLE topic.topic_groups (
    group_name       text    PRIMARY KEY,
    owner_role       name    NOT NULL,
    generation_id    integer NOT NULL DEFAULT 0,
    leader_member_id text,
    protocol_type    text,
    protocol_name    text,
    state            text    NOT NULL DEFAULT 'Empty'
        CHECK (state IN ('Empty', 'PreparingRebalance', 'CompletingRebalance', 'Stable', 'Dead')),
    expired_members  bigint  NOT NULL DEFAULT 0,
    rebalance_started_at timestamptz,
    pending_members  jsonb   NOT NULL DEFAULT '{}',
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE topic.topic_group_members (
    group_name         text        NOT NULL REFERENCES topic.topic_groups (group_name) ON DELETE CASCADE,
    member_id          text        NOT NULL,
    owner_role         name        NOT NULL,
    client_id          text,
    session_timeout_ms integer     NOT NULL,
    rebalance_ms       integer     NOT NULL,
    protocols          jsonb,
    assignment         jsonb,
    last_heartbeat_at  timestamptz NOT NULL DEFAULT now(),
    joined_generation  integer,
    PRIMARY KEY (group_name, member_id)
);

CREATE INDEX ON topic.topic_group_members (last_heartbeat_at);

CREATE TABLE topic.topic_offsets (
    schema_name      text     NOT NULL,
    topic            text     NOT NULL,
    group_name       text     NOT NULL REFERENCES topic.topic_groups (group_name) ON DELETE CASCADE,
    band             smallint NOT NULL,
    owner_role       name     NOT NULL,
    committed_offset bigint   NOT NULL DEFAULT -1,
    generation_id    integer  NOT NULL DEFAULT 0,
    PRIMARY KEY (schema_name, topic, group_name, band),
    FOREIGN KEY (schema_name, topic, band)
        REFERENCES topic.topic_band_position (schema_name, topic, band) ON DELETE CASCADE
);

CREATE TABLE topic.topic_producers (
    schema_name    text        NOT NULL,
    topic          text        NOT NULL,
    producer_id    bigint      NOT NULL,
    producer_epoch smallint    NOT NULL,
    band           smallint    NOT NULL,
    slot           smallint    NOT NULL CHECK (slot BETWEEN 0 AND 4),
    first_sequence integer     NOT NULL,
    last_sequence  integer     NOT NULL,
    base_published_at timestamptz NOT NULL,
    base_seq       bigint      NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (schema_name, topic, producer_id, band, slot),
    FOREIGN KEY (schema_name, topic, band)
        REFERENCES topic.topic_band_position (schema_name, topic, band) ON DELETE CASCADE
);

CREATE TABLE topic.producer_ids (
    producer_id bigint      PRIMARY KEY,
    owner_role   name        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    last_used_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE topic.topic_groups ENABLE ROW LEVEL SECURITY;
ALTER TABLE topic.topic_group_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE topic.topic_offsets ENABLE ROW LEVEL SECURITY;
CREATE POLICY owner_reads ON topic.topic_groups FOR SELECT
    USING (coalesce(pg_catalog.pg_has_role(current_user, pg_catalog.to_regrole(pg_catalog.quote_ident(owner_role)), 'USAGE'), false));
CREATE POLICY owner_reads ON topic.topic_group_members FOR SELECT
    USING (coalesce(pg_catalog.pg_has_role(current_user, pg_catalog.to_regrole(pg_catalog.quote_ident(owner_role)), 'USAGE'), false));
CREATE POLICY owner_reads ON topic.topic_offsets FOR SELECT
    USING (coalesce(pg_catalog.pg_has_role(current_user, pg_catalog.to_regrole(pg_catalog.quote_ident(owner_role)), 'USAGE'), false));

CREATE FUNCTION topic.band_count(schema_name text, topic text) RETURNS smallint
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    SELECT c.band_count FROM topic.topic_config c WHERE c.schema_name = $1 AND c.topic = $2
$$;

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

-- The letters of a topic that are past its retention.
CREATE INDEX share_dead_archived ON topic.share_dead (schema_name, topic, archived_at);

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

CREATE FUNCTION topic.refuse_forged_insert() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    RAISE EXCEPTION 'topic: an insert into %.% must not set log_offset, published_by or xact, or a published_at later than the current time',
        TG_TABLE_SCHEMA, TG_TABLE_NAME;
END
$$;

CREATE FUNCTION topic.raise_synchronous_commit(min_durability text) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    levels text[] := ARRAY['off', 'local', 'remote_write', 'on', 'remote_apply'];
    wanted text := CASE min_durability WHEN 'relaxed' THEN 'off' WHEN 'durable' THEN 'on' ELSE 'remote_apply' END;
BEGIN
    IF array_position(levels, wanted) > array_position(levels, current_setting('synchronous_commit')) THEN
        PERFORM set_config('synchronous_commit', wanted, true);
    END IF;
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

CREATE FUNCTION topic.publish_floor() RETURNS trigger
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

CREATE FUNCTION topic.ensure_partitions(schema_name text, topic text, ahead int) RETURNS void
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

CREATE FUNCTION topic.sync_copies(standby_names text) RETURNS int
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT CASE WHEN btrim(standby_names) = '' THEN 1
        ELSE 1 + coalesce((regexp_match(standby_names, '^\s*(?:(?:any|first)\s+)?(\d{1,9})\s*\(', 'i'))[1]::int, 1) END
$$;

CREATE FUNCTION topic.create_topic(
    topic text,
    band_count int DEFAULT 4,
    retention interval DEFAULT '7 days',
    min_durability text DEFAULT 'durable',
    partition_interval interval DEFAULT '1 day'
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET DateStyle = ISO SET TimeZone = UTC
AS $$
DECLARE
    s text := split_part(create_topic.topic, '.', 1);
    t text := substr(create_topic.topic, length(s) + 2);
    owner_name text := topic.caller();
BEGIN
    IF s !~ '^[A-Za-z0-9_-]{1,63}$' OR t !~ '^[A-Za-z0-9_-]{1,47}$' OR right(t, 2) <> '_q' THEN
        RAISE EXCEPTION 'topic.create_topic: % is not a valid topic name', create_topic.topic
            USING HINT = 'Use schema.table. The table ends in _q and has at most 47 characters from A-Z, a-z, 0-9, _ and -.';
    END IF;
    IF NOT has_schema_privilege(owner_name, s, 'CREATE') THEN
        RAISE EXCEPTION 'topic.create_topic: role % has no CREATE privilege on schema %', owner_name, s
            USING ERRCODE = '42501';
    END IF;
    IF current_setting('pg_topics.databases') <> ''
       AND NOT EXISTS (SELECT FROM unnest(string_to_array(current_setting('pg_topics.databases'), ',')) d(name)
                       WHERE btrim(d.name) = current_database()) THEN
        RAISE EXCEPTION 'topic.create_topic: database % is not in pg_topics.databases. No worker ever stamps its topics.',
            current_database()
            USING HINT = 'Add the database to pg_topics.databases and restart PostgreSQL.';
    END IF;
    IF min_durability IN ('durable', 'replicated') AND NOT current_setting('pg_topics.failover_is_fenced')::bool THEN
        RAISE EXCEPTION 'topic.create_topic: min_durability % needs pg_topics.failover_is_fenced = on', min_durability;
    END IF;
    IF min_durability = 'replicated' AND current_setting('synchronous_standby_names') = '' THEN
        RAISE EXCEPTION 'topic.create_topic: min_durability replicated needs synchronous_standby_names';
    END IF;

    INSERT INTO topic.topic_config (schema_name, topic, band_count, retention_interval, min_durability, partition_interval)
    VALUES (s, t, band_count, retention, min_durability, partition_interval);
    INSERT INTO topic.topic_band_position (schema_name, topic, band)
    SELECT s, t, b FROM generate_series(0, band_count - 1) b;

    EXECUTE format(
        'CREATE TABLE %I.%I (
            seq                bigint      NOT NULL GENERATED ALWAYS AS IDENTITY,
            log_offset         bigint,
            band               smallint    NOT NULL CHECK (band BETWEEN 0 AND %s),
            key                varchar(40),
            value              jsonb,
            headers            jsonb,
            published_by       name        NOT NULL DEFAULT current_user,
            published_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
            producer_timestamp timestamptz,
            xact               xid8        NOT NULL DEFAULT pg_current_xact_id(),
            PRIMARY KEY (published_at, seq)
        ) PARTITION BY RANGE (published_at)', s, t, band_count - 1);
    EXECUTE format('CREATE INDEX ON %I.%I (xact, seq) WHERE log_offset IS NULL', s, t);
    EXECUTE format('CREATE INDEX ON %I.%I USING brin (log_offset) WHERE log_offset IS NOT NULL', s, t);
    EXECUTE format(
        'CREATE TRIGGER topic_refuse_forged BEFORE INSERT ON %I.%I FOR EACH ROW
         WHEN (NEW.log_offset IS NOT NULL OR NEW.published_by <> current_user OR NEW.xact <> pg_current_xact_id()
               OR NEW.published_at > clock_timestamp() + interval ''1 second'')
         EXECUTE FUNCTION topic.refuse_forged_insert()', s, t);
    EXECUTE format(
        'CREATE TRIGGER topic_publish_floor BEFORE INSERT ON %I.%I FOR EACH STATEMENT
         EXECUTE FUNCTION topic.publish_floor()', s, t);
    EXECUTE format('ALTER TABLE %I.%I OWNER TO %I', s, t, owner_name);
    PERFORM topic.ensure_partitions(s, t, 1);
END
$$;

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

-- The upper bound of a range partition, from the text of its bound. NULL when it has none.
CREATE FUNCTION topic.partition_upper(bound text) RETURNS timestamptz
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT substring($1 FROM ' TO \(''([^'']+)''\)$')::timestamptz
$$;

CREATE FUNCTION topic.retention_next(schema_name text, topic text) RETURNS text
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

CREATE FUNCTION topic.reap() RETURNS void
LANGUAGE sql SET search_path = pg_catalog, pg_temp
AS $$
    DELETE FROM topic.producer_ids i
    WHERE i.last_used_at < now() - interval '7 days'
      AND NOT EXISTS (SELECT FROM topic.topic_producers p
                      WHERE p.producer_id = i.producer_id AND p.updated_at >= now() - interval '1 day');
    DELETE FROM topic.topic_producers WHERE updated_at < now() - interval '1 day';
    DELETE FROM topic.topic_groups g
    WHERE g.state = 'Empty'
      AND NOT starts_with(g.group_name, '__pg_topics_sync:')
      AND NOT EXISTS (SELECT FROM topic.topic_group_members m WHERE m.group_name = g.group_name)
      AND g.updated_at < now() - (
          SELECT max(c.offset_retention)
          FROM topic.topic_offsets o
          JOIN topic.topic_config c ON c.schema_name = o.schema_name AND c.topic = o.topic
          WHERE o.group_name = g.group_name
          HAVING bool_and(c.offset_retention IS NOT NULL));
    DELETE FROM topic.topic_groups g
    WHERE g.state = 'Empty'
      AND NOT starts_with(g.group_name, '__pg_topics_sync:')
      AND NOT EXISTS (SELECT FROM topic.topic_group_members m WHERE m.group_name = g.group_name)
      AND NOT EXISTS (SELECT FROM topic.topic_offsets o WHERE o.group_name = g.group_name)
      AND g.updated_at < now() - interval '1 day';
$$;

CREATE FUNCTION topic.sync_base_owner(base regclass, sync_key text) RETURNS name
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    who text := topic.caller();
    base_owner name;
BEGIN
    SELECT r.rolname INTO base_owner FROM pg_class k JOIN pg_roles r ON r.oid = k.relowner
    WHERE k.oid = sync_base_owner.base AND k.relkind IN ('r', 'p');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic: % is not an ordinary table', base;
    END IF;
    IF NOT pg_has_role(who, base_owner, 'USAGE') THEN
        RAISE EXCEPTION 'topic: role % is not a member of %, the owner of %', who, base_owner, base
            USING ERRCODE = '42501';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid = base AND a.attname = sync_base_owner.sync_key
                   AND a.attnum > 0 AND NOT a.attisdropped) THEN
        RAISE EXCEPTION 'topic: % has no column %', base, sync_base_owner.sync_key;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid = base AND a.attname = sync_base_owner.sync_key
                   AND a.attnotnull) THEN
        RAISE EXCEPTION 'topic: column % of % allows NULL', sync_base_owner.sync_key, base
            USING HINT = 'The sync key column must be NOT NULL.';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid = base AND a.attname = 'event_at'
                   AND a.atttypid = 'timestamptz'::regtype AND a.attnotnull AND NOT a.attisdropped) THEN
        RAISE EXCEPTION 'topic: % has no column event_at timestamptz NOT NULL', base;
    END IF;
    RETURN base_owner;
END
$$;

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

CREATE FUNCTION topic.attach(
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

CREATE FUNCTION topic.create_table_topic(
    table_name text,
    columns json,
    sync_key text,
    band_count int DEFAULT 4,
    retention interval DEFAULT '7 days',
    min_durability text DEFAULT 'durable'
) RETURNS text
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(table_name, '.', 1);
    t text := substr(table_name, length(s) + 2);
    defs text := '';
    c record;
BEGIN
    IF json_typeof(columns) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION 'topic.create_table_topic: columns must be a JSON object of "name": "type"';
    END IF;
    FOR c IN SELECT * FROM json_each(columns) LOOP
        IF json_typeof(c.value) <> 'string' OR to_regtype(c.value #>> '{}') IS NULL THEN
            RAISE EXCEPTION 'topic.create_table_topic: % is not a type', c.value;
        END IF;
        defs := defs || format('%I %s, ', c.key,
            format_type(to_regtype(c.value #>> '{}'), to_regtypemod(c.value #>> '{}')));
    END LOOP;
    EXECUTE format('CREATE TABLE %I.%I (%s event_at timestamptz NOT NULL, PRIMARY KEY (%I))', s, t, defs, sync_key);
    RETURN topic.attach(format('%I.%I', s, t)::regclass, sync_key, band_count, retention, min_durability);
END
$$;

CREATE FUNCTION topic.owned_topic(topic text, OUT schema_name text, OUT topic_name text)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    who text := topic.caller();
    owner_name name;
BEGIN
    schema_name := split_part(owned_topic.topic, '.', 1);
    topic_name := substr(owned_topic.topic, length(schema_name) + 2);
    SELECT pg_get_userbyid(k.relowner) INTO owner_name
    FROM topic.topic_config c
    JOIN pg_namespace n ON n.nspname = c.schema_name
    JOIN pg_class k ON k.relnamespace = n.oid AND k.relname = c.topic
    WHERE c.schema_name = owned_topic.schema_name AND c.topic = topic_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic: topic % does not exist', owned_topic.topic USING ERRCODE = '42P01';
    END IF;
    IF NOT pg_has_role(who, owner_name, 'USAGE') THEN
        RAISE EXCEPTION 'topic: role % is not a member of %, the owner of topic %', who, owner_name, owned_topic.topic
            USING ERRCODE = '42501';
    END IF;
END
$$;

CREATE FUNCTION topic.drop_topic(topic text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET lock_timeout = '2s'
AS $$
DECLARE
    q record;
BEGIN
    SELECT * INTO q FROM topic.owned_topic(drop_topic.topic);
    FOR attempt IN 1..3 LOOP
        BEGIN
            EXECUTE format('DROP TABLE %I.%I', q.schema_name, q.topic_name);
            EXIT;
        EXCEPTION WHEN lock_not_available THEN
            IF attempt = 3 THEN
                RAISE;
            END IF;
        END;
    END LOOP;
    IF EXISTS (SELECT FROM topic.topic_config c WHERE c.schema_name = q.schema_name AND c.topic = q.topic_name) THEN
        RAISE EXCEPTION 'topic.drop_topic: the control rows of topic % remain after the drop', drop_topic.topic;
    END IF;
END
$$;

CREATE FUNCTION topic.set_retention(topic text, retention interval) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.topic_config c SET retention_interval = $2
    FROM topic.owned_topic($1) q WHERE c.schema_name = q.schema_name AND c.topic = q.topic_name
$$;

CREATE FUNCTION topic.set_backlog_limit(topic text, max_backlog_age interval) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.topic_config c SET max_backlog_age = $2
    FROM topic.owned_topic($1) q WHERE c.schema_name = q.schema_name AND c.topic = q.topic_name
$$;

CREATE FUNCTION topic.set_sync_enabled(topic text, enabled boolean) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.topic_config c SET sync_enabled = $2
    FROM topic.owned_topic($1) q WHERE c.schema_name = q.schema_name AND c.topic = q.topic_name
$$;

CREATE FUNCTION topic.set_durability(topic text, tier text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
BEGIN
    SELECT * INTO q FROM topic.owned_topic(set_durability.topic);
    IF tier IN ('durable', 'replicated') AND NOT current_setting('pg_topics.failover_is_fenced')::bool THEN
        RAISE EXCEPTION 'topic.set_durability: min_durability % needs pg_topics.failover_is_fenced = on', tier;
    END IF;
    IF tier = 'replicated' AND current_setting('synchronous_standby_names') = '' THEN
        RAISE EXCEPTION 'topic.set_durability: min_durability replicated needs synchronous_standby_names';
    END IF;
    UPDATE topic.topic_config c SET min_durability = tier
    WHERE c.schema_name = q.schema_name AND c.topic = q.topic_name;
END
$$;

CREATE FUNCTION topic.set_sync(topic text, base regclass, sync_key text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
    sync_owner name;
BEGIN
    SELECT * INTO q FROM topic.owned_topic(set_sync.topic);
    SELECT g.owner_role INTO sync_owner FROM topic.topic_groups g
    WHERE g.group_name = '__pg_topics_sync:' || q.schema_name || '.' || q.topic_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic.set_sync: topic % has no sync', set_sync.topic USING HINT = 'Use topic.attach first.';
    END IF;
    IF topic.sync_base_owner(base, set_sync.sync_key) <> sync_owner THEN
        RAISE EXCEPTION 'topic.set_sync: the owner of % is not %, the owner of the sync of topic %',
            base, sync_owner, set_sync.topic;
    END IF;
    UPDATE topic.topic_config c SET sync_table = base, sync_key = set_sync.sync_key
    WHERE c.schema_name = q.schema_name AND c.topic = q.topic_name;
END
$$;

CREATE FUNCTION topic.grant_publish(topic text, role name) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
BEGIN
    SELECT * INTO q FROM topic.owned_topic(grant_publish.topic);
    IF role = 'public' THEN
        RAISE EXCEPTION 'topic.grant_publish: the role name public means every role, so grant_publish refuses it'
            USING ERRCODE = '22023', HINT = 'To give it to every role on purpose, run GRANT INSERT (band, key, value, headers, producer_timestamp) ON the queue table TO PUBLIC.';
    END IF;
    EXECUTE format('GRANT INSERT (band, key, value, headers, producer_timestamp) ON %I.%I TO %I',
        q.schema_name, q.topic_name, role);
END
$$;

CREATE FUNCTION topic.grant_consume(topic text, role name) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
BEGIN
    SELECT * INTO q FROM topic.owned_topic(grant_consume.topic);
    IF role = 'public' THEN
        RAISE EXCEPTION 'topic.grant_consume: the role name public means every role, so grant_consume refuses it'
            USING ERRCODE = '22023', HINT = 'To give it to every role on purpose, run GRANT SELECT ON the queue table TO PUBLIC.';
    END IF;
    EXECUTE format('GRANT SELECT ON %I.%I TO %I', q.schema_name, q.topic_name, role);
END
$$;

CREATE FUNCTION topic.band_offsets(topic text) RETURNS TABLE (band smallint, oldest_offset bigint, next_offset bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(band_offsets.topic, '.', 1);
    t text := substr(band_offsets.topic, length(s) + 2);
BEGIN
    IF NOT EXISTS (SELECT FROM topic.topic_config c WHERE c.schema_name = s AND c.topic = t) THEN
        RAISE EXCEPTION 'topic.band_offsets: role % may not read topic %', topic.caller(), band_offsets.topic
            USING ERRCODE = '42501';
    ELSIF NOT has_table_privilege(topic.caller(), format('%I.%I', s, t), 'SELECT') THEN
        RAISE EXCEPTION 'topic.band_offsets: role % may not read topic %', topic.caller(), band_offsets.topic
            USING ERRCODE = '42501';
    END IF;
    RETURN QUERY SELECT p.band, p.oldest_offset, p.next_offset FROM topic.topic_band_position p
    WHERE p.schema_name = s AND p.topic = t ORDER BY p.band;
END
$$;

CREATE FUNCTION topic.kafka_topics(names text[]) RETURNS TABLE (topic text, band_count smallint, visible boolean)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    SELECT c.schema_name || '.' || c.topic, c.band_count,
           has_table_privilege(topic.caller(), r.oid, 'SELECT')
           OR has_any_column_privilege(topic.caller(), r.oid, 'INSERT')
    FROM topic.topic_config c
    JOIN pg_namespace n ON n.nspname = c.schema_name
    JOIN pg_class r ON r.relnamespace = n.oid AND r.relname = c.topic
    WHERE $1 IS NULL OR c.schema_name || '.' || c.topic = ANY ($1)
    ORDER BY 1
$$;

CREATE SEQUENCE topic.producer_id_seq;

CREATE FUNCTION topic.init_producer_id() RETURNS bigint
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    INSERT INTO topic.producer_ids (producer_id, owner_role) VALUES (nextval('topic.producer_id_seq'), topic.caller())
    RETURNING producer_id
$$;

CREATE FUNCTION topic.produce_check(schema_name text, topic text, producer_id bigint, epoch smallint,
                                    band smallint, first_seq int, last_seq int,
                                    row_published_at timestamptz, row_seq bigint,
                                    OUT duplicate boolean, OUT base_published_at timestamptz, OUT base_seq bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    queue regclass := to_regclass(format('%I.%I', produce_check.schema_name, produce_check.topic));
    owner name;
    used timestamptz;
    ring topic.topic_producers[];
    ring_epoch smallint;
    newest smallint;
BEGIN
    IF queue IS NULL
       OR NOT EXISTS (SELECT FROM topic.topic_config c
                      WHERE c.schema_name = produce_check.schema_name AND c.topic = produce_check.topic)
       OR NOT has_any_column_privilege(topic.caller(), queue, 'INSERT') THEN
        RAISE EXCEPTION 'topic.produce_check: role % may not write topic %.%',
            topic.caller(), produce_check.schema_name, produce_check.topic USING ERRCODE = '42501';
    END IF;
    -- A retry on a new connection waits here until its first attempt commits or aborts, and then sees its ring row.
    SELECT i.owner_role, i.last_used_at INTO owner, used
    FROM topic.producer_ids i WHERE i.producer_id = produce_check.producer_id FOR UPDATE;
    IF NOT coalesce(pg_has_role(topic.caller(), to_regrole(quote_ident(owner)), 'USAGE'), false) THEN
        RAISE EXCEPTION 'topic.produce_check: producer % is not known to role %', produce_check.producer_id, topic.caller()
            USING ERRCODE = 'PT004';
    END IF;
    IF used < now() - interval '1 minute' THEN
        UPDATE topic.producer_ids i SET last_used_at = now() WHERE i.producer_id = produce_check.producer_id;
    END IF;
    ring := ARRAY(SELECT p FROM topic.topic_producers p
                  WHERE p.schema_name = produce_check.schema_name AND p.topic = produce_check.topic
                    AND p.producer_id = produce_check.producer_id AND p.band = produce_check.band);
    ring_epoch := (SELECT max(r.producer_epoch) FROM unnest(ring) r);
    IF epoch < ring_epoch THEN
        RAISE EXCEPTION 'topic.produce_check: producer % sent epoch %, which is older than epoch %',
            produce_check.producer_id, epoch, ring_epoch USING ERRCODE = 'PT003';
    ELSIF epoch > ring_epoch THEN
        DELETE FROM topic.topic_producers p
        WHERE p.schema_name = produce_check.schema_name AND p.topic = produce_check.topic
          AND p.producer_id = produce_check.producer_id AND p.band = produce_check.band;
        ring := '{}';
    END IF;
    SELECT true, r.base_published_at, r.base_seq INTO duplicate, base_published_at, base_seq
    FROM unnest(ring) r WHERE r.first_sequence = first_seq;
    IF duplicate THEN
        RETURN;
    END IF;
    SELECT r.slot INTO newest FROM unnest(ring) r
    WHERE CASE WHEN r.last_sequence = 2147483647 THEN 0 ELSE r.last_sequence + 1 END = first_seq;
    IF cardinality(ring) = 0 AND first_seq <> 0 AND ring_epoch IS NULL THEN
        RAISE EXCEPTION 'topic.produce_check: producer % has no state on %.% band %, and sent sequence %, not 0',
            produce_check.producer_id, produce_check.schema_name, produce_check.topic, produce_check.band, first_seq
            USING ERRCODE = 'PT004';
    END IF;
    IF (cardinality(ring) > 0 AND newest IS NULL) OR (cardinality(ring) = 0 AND first_seq <> 0) THEN
        RAISE EXCEPTION 'topic.produce_check: producer % sent sequence % on %.% band %, which is not the next sequence',
            produce_check.producer_id, first_seq, produce_check.schema_name, produce_check.topic, produce_check.band
            USING ERRCODE = 'PT002';
    END IF;
    INSERT INTO topic.topic_producers
        (schema_name, topic, producer_id, producer_epoch, band, slot, first_sequence, last_sequence,
         base_published_at, base_seq)
    VALUES (produce_check.schema_name, produce_check.topic, produce_check.producer_id, epoch, produce_check.band,
            coalesce((newest + 1) % 5, 0), first_seq, last_seq, row_published_at, row_seq)
    ON CONFLICT ON CONSTRAINT topic_producers_pkey DO UPDATE
    SET producer_epoch = EXCLUDED.producer_epoch, first_sequence = EXCLUDED.first_sequence,
        last_sequence = EXCLUDED.last_sequence, base_published_at = EXCLUDED.base_published_at,
        base_seq = EXCLUDED.base_seq, updated_at = now();
    SELECT false, row_published_at, row_seq INTO duplicate, base_published_at, base_seq;
END
$$;

CREATE FUNCTION topic.fetch(topic text, band int, from_offset bigint, max_rows int DEFAULT 500, filter jsonb DEFAULT NULL)
RETURNS TABLE (log_offset bigint, key text, value jsonb, headers jsonb, published_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part($1, '.', 1);
    t text := substr($1, length(s) + 2);
    oldest bigint;
BEGIN
    SELECT b.oldest_offset INTO oldest FROM topic.band_offsets($1) b WHERE b.band = $2;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic.fetch: topic % has no band %', $1, $2 USING ERRCODE = '42P01';
    END IF;
    IF from_offset < oldest THEN
        RAISE EXCEPTION 'topic.fetch: offset % is below the oldest offset % of band % of topic %',
            from_offset, oldest, $2, $1 USING ERRCODE = 'PT001';
    END IF;
    RETURN QUERY EXECUTE format(
        'SELECT q.log_offset, q.key::text, q.value, q.headers, q.published_at FROM %I.%I q
         WHERE q.band = $1 AND q.log_offset >= $2 AND ($4 IS NULL OR q.value @> $4)
         ORDER BY q.log_offset LIMIT $3', s, t)
        USING $2, from_offset, max_rows, filter;
END
$$;

CREATE FUNCTION topic.offset_for_time(topic text, band int, ts timestamptz) RETURNS bigint
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(offset_for_time.topic, '.', 1);
    t text := substr(offset_for_time.topic, length(s) + 2);
    found_offset bigint;
BEGIN
    EXECUTE format('SELECT min(q.log_offset) FROM %I.%I q WHERE q.band = $1 AND q.published_at >= $2', s, t)
        INTO found_offset USING offset_for_time.band, ts;
    RETURN found_offset;
END
$$;

CREATE FUNCTION topic.wire_bytes(value jsonb) RETURNS bytea
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT CASE WHEN jsonb_typeof(value) = 'string'
                 AND value #>> '{}' ~ '^([A-Za-z0-9+/]{4})*([A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$'
           THEN decode(value #>> '{}', 'base64') END
$$;

CREATE FUNCTION topic.group_rebalance(group_name text) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF EXISTS (SELECT FROM topic.topic_group_members m WHERE m.group_name = group_rebalance.group_name) THEN
        UPDATE topic.topic_groups g
        SET state = 'PreparingRebalance', updated_at = now(),
            rebalance_started_at = CASE WHEN g.state = 'PreparingRebalance' THEN g.rebalance_started_at ELSE now() END
        WHERE g.group_name = group_rebalance.group_name;
    ELSE
        UPDATE topic.topic_groups g
        SET state = 'Empty', generation_id = g.generation_id + 1, leader_member_id = NULL, protocol_type = NULL,
            protocol_name = NULL, rebalance_started_at = NULL, updated_at = now()
        WHERE g.group_name = group_rebalance.group_name;
    END IF;
    PERFORM pg_notify('pg_topics_group', group_rebalance.group_name);
END
$$;

CREATE FUNCTION topic.expire_members(group_name text) RETURNS int
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    n int;
BEGIN
    DELETE FROM topic.topic_group_members m
    WHERE m.group_name = expire_members.group_name
      AND m.last_heartbeat_at < now() - m.session_timeout_ms * interval '1 millisecond';
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n > 0 THEN
        UPDATE topic.topic_groups g SET expired_members = g.expired_members + n
        WHERE g.group_name = expire_members.group_name;
        PERFORM topic.group_rebalance(expire_members.group_name);
    END IF;
    RETURN n;
END
$$;

CREATE FUNCTION topic.group_protocol(group_name text) RETURNS text
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    WITH offers AS (
        SELECT m.member_id, p.value->>'name' AS name, p.i
        FROM topic.topic_group_members m, jsonb_array_elements(m.protocols) WITH ORDINALITY p(value, i)
        WHERE m.group_name = $1),
    common AS (
        SELECT o.name FROM offers o GROUP BY o.name
        HAVING count(DISTINCT o.member_id) = (SELECT count(DISTINCT a.member_id) FROM offers a)),
    votes AS (
        SELECT DISTINCT ON (o.member_id) o.name FROM offers o JOIN common c ON c.name = o.name
        ORDER BY o.member_id, o.i)
    SELECT v.name FROM votes v GROUP BY v.name ORDER BY count(*) DESC, v.name LIMIT 1
$$;

CREATE FUNCTION topic.group_enter(group_name text) RETURNS text
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    g topic.topic_groups;
    from_empty boolean;
    all_rejoined boolean;
    longest int;
BEGIN
    SELECT * INTO g FROM topic.topic_groups t WHERE t.group_name = group_enter.group_name;
    IF NOT FOUND THEN
        RETURN 'UNKNOWN_MEMBER_ID';
    END IF;
    IF NOT coalesce(pg_has_role(topic.caller(), to_regrole(quote_ident(g.owner_role)), 'USAGE'),
                    (SELECT r.rolsuper FROM pg_roles r WHERE r.rolname = topic.caller()), false) THEN
        RETURN 'GROUP_AUTHORIZATION_FAILED';
    END IF;
    PERFORM FROM topic.topic_groups t WHERE t.group_name = g.group_name FOR UPDATE;
    IF NOT FOUND THEN
        RETURN 'UNKNOWN_MEMBER_ID';
    END IF;
    PERFORM topic.expire_members(g.group_name);
    SELECT * INTO g FROM topic.topic_groups t WHERE t.group_name = g.group_name;
    IF g.state <> 'PreparingRebalance' THEN
        RETURN NULL;
    END IF;
    from_empty := g.leader_member_id IS NULL;
    SELECT bool_and(m.joined_generation = g.generation_id), max(m.rebalance_ms) INTO all_rejoined, longest
    FROM topic.topic_group_members m WHERE m.group_name = g.group_name;
    IF from_empty THEN
        longest := least(longest, current_setting('pg_topics.group_initial_rebalance_delay_ms')::int);
    END IF;
    IF (from_empty OR NOT all_rejoined) AND now() < g.rebalance_started_at + longest * interval '1 millisecond' THEN
        RETURN NULL;
    END IF;
    DELETE FROM topic.topic_group_members m
    WHERE m.group_name = g.group_name AND m.joined_generation IS DISTINCT FROM g.generation_id;
    IF NOT EXISTS (SELECT FROM topic.topic_group_members m WHERE m.group_name = g.group_name) THEN
        PERFORM topic.group_rebalance(g.group_name);
        RETURN NULL;
    END IF;
    UPDATE topic.topic_group_members m SET assignment = NULL WHERE m.group_name = g.group_name;
    UPDATE topic.topic_groups t
    SET generation_id = t.generation_id + 1, state = 'CompletingRebalance', rebalance_started_at = NULL,
        updated_at = now(), protocol_name = topic.group_protocol(t.group_name),
        leader_member_id = (SELECT m.member_id FROM topic.topic_group_members m WHERE m.group_name = t.group_name
                            ORDER BY m.member_id IS NOT DISTINCT FROM t.leader_member_id DESC, m.member_id LIMIT 1)
    WHERE t.group_name = g.group_name;
    PERFORM pg_notify('pg_topics_group', g.group_name);
    RETURN NULL;
END
$$;

CREATE FUNCTION topic.expire_groups() RETURNS void
LANGUAGE sql SET search_path = pg_catalog, pg_temp
AS $$
    SELECT topic.group_enter(d.group_name)
    FROM (SELECT DISTINCT m.group_name FROM topic.topic_group_members m
          WHERE m.last_heartbeat_at < now() - current_setting('pg_topics.group_min_session_ms')::int * interval '1 millisecond'
            AND m.last_heartbeat_at < now() - m.session_timeout_ms * interval '1 millisecond') d
$$;

CREATE FUNCTION topic.group_join_poll(
    group_name text, INOUT member_id text,
    OUT error text, OUT generation_id int, OUT protocol_name text, OUT leader_id text, OUT members jsonb)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    g topic.topic_groups;
    me topic.topic_group_members;
BEGIN
    error := topic.group_enter(group_join_poll.group_name);
    IF error IS NOT NULL THEN
        RETURN;
    END IF;
    SELECT * INTO g FROM topic.topic_groups t WHERE t.group_name = group_join_poll.group_name;
    UPDATE topic.topic_group_members m SET last_heartbeat_at = now()
    WHERE m.group_name = g.group_name AND m.member_id = group_join_poll.member_id
    RETURNING * INTO me;
    IF NOT FOUND THEN
        error := 'UNKNOWN_MEMBER_ID';
        RETURN;
    END IF;
    IF g.state = 'PreparingRebalance' AND me.joined_generation = g.generation_id THEN
        RETURN;
    END IF;
    IF g.state = 'PreparingRebalance' OR me.joined_generation <> g.generation_id - 1 THEN
        error := 'REBALANCE_IN_PROGRESS';
        RETURN;
    END IF;
    error := 'NONE';
    generation_id := g.generation_id;
    protocol_name := g.protocol_name;
    leader_id := g.leader_member_id;
    SELECT coalesce(jsonb_agg(jsonb_build_object('member_id', m.member_id, 'metadata', p.value->'metadata')
                              ORDER BY m.member_id), '[]')
    INTO members
    FROM topic.topic_group_members m, jsonb_array_elements(m.protocols) p(value)
    WHERE m.group_name = g.group_name AND p.value->>'name' = g.protocol_name
      AND g.leader_member_id = group_join_poll.member_id;
END
$$;

CREATE FUNCTION topic.group_join(
    group_name text, INOUT member_id text, client_id text, session_ms int, rebalance_ms int,
    protocol_type text, protocols jsonb,
    OUT error text, OUT generation_id int, OUT protocol_name text, OUT leader_id text, OUT members jsonb)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    g topic.topic_groups;
BEGIN
    IF group_join.group_name = '' OR starts_with(group_join.group_name, '__pg_topics_sync:') THEN
        error := 'INVALID_GROUP_ID';
        RETURN;
    END IF;
    IF session_ms IS NULL OR rebalance_ms IS NULL OR rebalance_ms < 0
       OR session_ms NOT BETWEEN current_setting('pg_topics.group_min_session_ms')::int
                             AND current_setting('pg_topics.group_max_session_ms')::int THEN
        error := 'INVALID_SESSION_TIMEOUT';
        RETURN;
    END IF;
    IF jsonb_typeof(protocols) IS DISTINCT FROM 'array' OR protocols = '[]' THEN
        error := 'INCONSISTENT_GROUP_PROTOCOL';
        RETURN;
    END IF;
    IF EXISTS (SELECT FROM jsonb_array_elements(protocols) p(value)
               WHERE jsonb_typeof(p.value->'name') IS DISTINCT FROM 'string') THEN
        error := 'INCONSISTENT_GROUP_PROTOCOL';
        RETURN;
    END IF;
    INSERT INTO topic.topic_groups (group_name, owner_role) VALUES (group_join.group_name, topic.caller())
    ON CONFLICT DO NOTHING;
    error := topic.group_enter(group_join.group_name);
    IF error IS NOT NULL THEN
        RETURN;
    END IF;
    SELECT * INTO g FROM topic.topic_groups t WHERE t.group_name = group_join.group_name;
    IF member_id = '' THEN
        member_id := coalesce(client_id, '') || '-' || gen_random_uuid();
        UPDATE topic.topic_groups t
        SET updated_at = now(),
            pending_members = jsonb_build_object(group_join.member_id, now() + session_ms * interval '1 millisecond')
                || (SELECT coalesce(jsonb_object_agg(p.key, p.value), '{}') FROM jsonb_each_text(t.pending_members) p
                    WHERE p.value::timestamptz > now())
        WHERE t.group_name = g.group_name;
        error := 'MEMBER_ID_REQUIRED';
        RETURN;
    END IF;
    IF NOT EXISTS (SELECT FROM topic.topic_group_members m
                   WHERE m.group_name = g.group_name AND m.member_id = group_join.member_id)
       AND NOT coalesce((g.pending_members ->> group_join.member_id)::timestamptz > now(), false) THEN
        error := 'UNKNOWN_MEMBER_ID';
        RETURN;
    END IF;
    IF (g.protocol_type IS DISTINCT FROM group_join.protocol_type
        AND EXISTS (SELECT FROM topic.topic_group_members m
                    WHERE m.group_name = g.group_name AND m.member_id <> group_join.member_id))
       OR NOT EXISTS (SELECT FROM jsonb_array_elements(protocols) p(value)
                      WHERE NOT EXISTS (SELECT FROM topic.topic_group_members m
                                        WHERE m.group_name = g.group_name AND m.member_id <> group_join.member_id
                                          AND NOT m.protocols @> jsonb_build_array(jsonb_build_object('name', p.value->'name')))) THEN
        error := 'INCONSISTENT_GROUP_PROTOCOL';
        RETURN;
    END IF;
    IF EXISTS (SELECT FROM topic.topic_group_members m
               WHERE m.group_name = g.group_name AND m.member_id = group_join.member_id
                 AND m.joined_generation = g.generation_id - 1 AND m.protocols = group_join.protocols
                 AND (g.state = 'CompletingRebalance' OR (g.state = 'Stable' AND m.member_id <> g.leader_member_id))) THEN
        SELECT p.error, p.generation_id, p.protocol_name, p.leader_id, p.members
        INTO error, generation_id, protocol_name, leader_id, members
        FROM topic.group_join_poll(g.group_name, group_join.member_id) p;
        RETURN;
    END IF;
    INSERT INTO topic.topic_group_members AS m
        (group_name, member_id, owner_role, client_id, session_timeout_ms, rebalance_ms, protocols, joined_generation)
    VALUES (g.group_name, group_join.member_id, g.owner_role, client_id, session_ms, rebalance_ms, protocols, g.generation_id)
    ON CONFLICT ON CONSTRAINT topic_group_members_pkey DO UPDATE
    SET client_id = EXCLUDED.client_id, session_timeout_ms = EXCLUDED.session_timeout_ms,
        rebalance_ms = EXCLUDED.rebalance_ms, protocols = EXCLUDED.protocols,
        joined_generation = EXCLUDED.joined_generation, last_heartbeat_at = now();
    UPDATE topic.topic_groups t
    SET protocol_type = group_join.protocol_type, pending_members = t.pending_members - group_join.member_id
    WHERE t.group_name = g.group_name;
    PERFORM topic.group_rebalance(g.group_name);
    SELECT p.error, p.generation_id, p.protocol_name, p.leader_id, p.members
    INTO error, generation_id, protocol_name, leader_id, members
    FROM topic.group_join_poll(g.group_name, group_join.member_id) p;
END
$$;

CREATE FUNCTION topic.group_sync_poll(group_name text, member_id text, generation int, OUT error text, OUT assignment jsonb)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    g topic.topic_groups;
    me topic.topic_group_members;
BEGIN
    error := topic.group_enter(group_sync_poll.group_name);
    IF error IS NOT NULL THEN
        RETURN;
    END IF;
    SELECT * INTO g FROM topic.topic_groups t WHERE t.group_name = group_sync_poll.group_name;
    UPDATE topic.topic_group_members m SET last_heartbeat_at = now()
    WHERE m.group_name = g.group_name AND m.member_id = group_sync_poll.member_id
    RETURNING * INTO me;
    IF NOT FOUND THEN
        error := 'UNKNOWN_MEMBER_ID';
    ELSIF generation <> g.generation_id THEN
        error := 'ILLEGAL_GENERATION';
    ELSIF g.state = 'PreparingRebalance' THEN
        error := 'REBALANCE_IN_PROGRESS';
    ELSIF g.state = 'Stable' THEN
        error := 'NONE';
        assignment := me.assignment;
    END IF;
END
$$;

CREATE FUNCTION topic.group_sync(group_name text, member_id text, generation int, assignments jsonb,
    OUT error text, OUT assignment jsonb)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    g topic.topic_groups;
BEGIN
    error := topic.group_enter(group_sync.group_name);
    IF error IS NOT NULL THEN
        RETURN;
    END IF;
    SELECT * INTO g FROM topic.topic_groups t WHERE t.group_name = group_sync.group_name;
    IF g.state = 'CompletingRebalance' AND g.generation_id = generation AND g.leader_member_id = group_sync.member_id THEN
        UPDATE topic.topic_group_members m SET assignment = assignments -> m.member_id WHERE m.group_name = g.group_name;
        UPDATE topic.topic_groups t SET state = 'Stable', updated_at = now() WHERE t.group_name = g.group_name;
        PERFORM pg_notify('pg_topics_group', g.group_name);
    END IF;
    SELECT p.error, p.assignment INTO error, assignment
    FROM topic.group_sync_poll(g.group_name, group_sync.member_id, generation) p;
END
$$;

CREATE FUNCTION topic.group_heartbeat(group_name text, member_id text, generation int) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    err text := topic.group_enter(group_heartbeat.group_name);
    g topic.topic_groups;
BEGIN
    IF err IS NOT NULL THEN
        RETURN err;
    END IF;
    UPDATE topic.topic_group_members m SET last_heartbeat_at = now()
    WHERE m.group_name = group_heartbeat.group_name AND m.member_id = group_heartbeat.member_id;
    IF NOT FOUND THEN
        RETURN 'UNKNOWN_MEMBER_ID';
    END IF;
    SELECT * INTO g FROM topic.topic_groups t WHERE t.group_name = group_heartbeat.group_name;
    IF generation <> g.generation_id THEN
        RETURN 'ILLEGAL_GENERATION';
    END IF;
    IF g.state = 'PreparingRebalance' THEN
        RETURN 'REBALANCE_IN_PROGRESS';
    END IF;
    RETURN 'NONE';
END
$$;

CREATE FUNCTION topic.group_leave(group_name text, member_id text) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    err text := topic.group_enter(group_leave.group_name);
BEGIN
    IF err IS NOT NULL THEN
        RETURN err;
    END IF;
    DELETE FROM topic.topic_group_members m
    WHERE m.group_name = group_leave.group_name AND m.member_id = group_leave.member_id;
    IF NOT FOUND THEN
        RETURN 'UNKNOWN_MEMBER_ID';
    END IF;
    PERFORM topic.group_rebalance(group_leave.group_name);
    RETURN 'NONE';
END
$$;

CREATE FUNCTION topic.commit_offset(topic text, group_name text, band int, new_offset bigint, generation int) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(commit_offset.topic, '.', 1);
    t text := substr(commit_offset.topic, length(s) + 2);
    queue regclass := to_regclass(format('%I.%I', s, t));
    err text;
    n bigint;
    k int;
    readable boolean := queue IS NOT NULL
        AND EXISTS (SELECT FROM topic.topic_config c WHERE c.schema_name = s AND c.topic = t)
        AND has_table_privilege(topic.caller(), queue, 'SELECT');
BEGIN
    IF commit_offset.group_name = '' OR starts_with(commit_offset.group_name, '__pg_topics_sync:') THEN
        RETURN 'INVALID_GROUP_ID';
    END IF;
    IF commit_offset.generation = -1 AND readable THEN
        INSERT INTO topic.topic_groups (group_name, owner_role) VALUES (commit_offset.group_name, topic.caller())
        ON CONFLICT DO NOTHING;
    END IF;
    err := topic.group_enter(commit_offset.group_name);
    IF err IS NOT NULL THEN
        RETURN err;
    END IF;
    IF NOT readable THEN
        RETURN 'TOPIC_AUTHORIZATION_FAILED';
    END IF;
    IF new_offset IS NULL OR new_offset < 0 THEN
        RETURN 'OFFSET_OUT_OF_RANGE';
    END IF;
    n := least(new_offset, (SELECT p.next_offset FROM topic.topic_band_position p
                            WHERE p.schema_name = s AND p.topic = t AND p.band = commit_offset.band));
    BEGIN
        INSERT INTO topic.topic_offsets AS o
            (schema_name, topic, group_name, band, owner_role, committed_offset, generation_id)
        SELECT s, t, g.group_name, commit_offset.band, g.owner_role, n, g.generation_id
        FROM topic.topic_groups g
        WHERE g.group_name = commit_offset.group_name
          AND (g.generation_id = commit_offset.generation OR (commit_offset.generation = -1 AND g.state = 'Empty'))
        ON CONFLICT ON CONSTRAINT topic_offsets_pkey DO UPDATE
        SET committed_offset = EXCLUDED.committed_offset, generation_id = EXCLUDED.generation_id
        WHERE o.generation_id <= EXCLUDED.generation_id;
        GET DIAGNOSTICS k = ROW_COUNT;
    EXCEPTION WHEN foreign_key_violation OR numeric_value_out_of_range THEN
        RETURN 'UNKNOWN_TOPIC_OR_PARTITION';
    END;
    IF k = 1 THEN
        RETURN 'NONE';
    END IF;
    RETURN 'ILLEGAL_GENERATION';
END
$$;

CREATE FUNCTION topic.fetch_offset(topic text, group_name text, band int) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(fetch_offset.topic, '.', 1);
    t text := substr(fetch_offset.topic, length(s) + 2);
    queue regclass := to_regclass(format('%I.%I', s, t));
    group_owner name;
BEGIN
    SELECT g.owner_role INTO group_owner FROM topic.topic_groups g WHERE g.group_name = fetch_offset.group_name;
    IF NOT coalesce(pg_has_role(topic.caller(), to_regrole(quote_ident(group_owner)), 'USAGE'), group_owner IS NULL)
       OR queue IS NULL
       OR NOT EXISTS (SELECT FROM topic.topic_config c WHERE c.schema_name = s AND c.topic = t)
       OR NOT has_table_privilege(topic.caller(), queue, 'SELECT') THEN
        RAISE EXCEPTION 'topic.fetch_offset: role % may not read group % on topic %',
            topic.caller(), fetch_offset.group_name, fetch_offset.topic USING ERRCODE = '42501';
    END IF;
    RETURN (SELECT o.committed_offset FROM topic.topic_offsets o
            WHERE o.schema_name = s AND o.topic = t AND o.group_name = fetch_offset.group_name AND o.band = fetch_offset.band);
END
$$;

CREATE FUNCTION topic.delete_group(group_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    err text;
BEGIN
    IF starts_with(delete_group.group_name, '__pg_topics_sync:') THEN
        RAISE EXCEPTION 'topic.delete_group: the group name % is reserved for the sync', delete_group.group_name
            USING ERRCODE = '42501';
    END IF;
    err := topic.group_enter(delete_group.group_name);
    IF err = 'UNKNOWN_MEMBER_ID' THEN
        RAISE EXCEPTION 'topic.delete_group: group % does not exist', delete_group.group_name USING ERRCODE = '42704';
    END IF;
    IF err = 'GROUP_AUTHORIZATION_FAILED' THEN
        RAISE EXCEPTION 'topic.delete_group: role % may not delete group %', topic.caller(), delete_group.group_name
            USING ERRCODE = '42501';
    END IF;
    IF EXISTS (SELECT FROM topic.topic_group_members m WHERE m.group_name = delete_group.group_name) THEN
        RAISE EXCEPTION 'topic.delete_group: group % has members', delete_group.group_name USING ERRCODE = '55006';
    END IF;
    DELETE FROM topic.topic_groups g WHERE g.group_name = delete_group.group_name;
END
$$;

CREATE FUNCTION topic.ddl_end() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
BEGIN
    IF EXISTS (
        SELECT FROM pg_event_trigger_ddl_commands() d
        JOIN pg_trigger g ON g.tgrelid = d.objid AND g.tgfoid = 'topic.publish_floor()'::regprocedure
        JOIN pg_class r ON r.oid = d.objid
        JOIN pg_namespace n ON n.oid = r.relnamespace
        WHERE d.classid = 'pg_class'::regclass
          AND NOT EXISTS (SELECT FROM topic.topic_config c WHERE c.schema_name = n.nspname AND c.topic = r.relname))
    THEN
        RAISE EXCEPTION 'topic: a queue table must keep its name and schema'
            USING HINT = 'Make a new topic with topic.create_topic, and drop the old one with topic.drop_topic.';
    END IF;
    BEGIN
        FOR q IN
            SELECT c.schema_name, c.topic, c.band_count,
                   array_agg(pg_get_constraintdef(k.oid)) FILTER (WHERE k.oid IS NOT NULL) AS checks
            FROM (SELECT DISTINCT d.objid FROM pg_event_trigger_ddl_commands() d
                  WHERE d.classid = 'pg_class'::regclass) d
            JOIN pg_class r ON r.oid = d.objid
            JOIN pg_namespace n ON n.oid = r.relnamespace
            JOIN topic.topic_config c ON c.schema_name = n.nspname AND c.topic = r.relname
            LEFT JOIN pg_attribute a ON a.attrelid = r.oid AND a.attname = 'band'
            LEFT JOIN pg_constraint k ON k.conrelid = r.oid AND k.contype = 'c' AND a.attnum = ANY (k.conkey)
            GROUP BY c.schema_name, c.topic, c.band_count
        LOOP
            IF q.checks IS DISTINCT FROM ARRAY[format('CHECK (((band >= 0) AND (band <= %s)))', q.band_count - 1)] THEN
                RAISE WARNING 'topic: the CHECK constraints on band of %.% are %, which do not match band_count %',
                    q.schema_name, q.topic, q.checks, q.band_count;
            END IF;
        END LOOP;
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'topic: the % event trigger failed on %: %', TG_EVENT, TG_TAG, SQLERRM;
    END;
END
$$;

CREATE FUNCTION topic.sql_drop() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    r record;
BEGIN
    FOR r IN
        UPDATE topic.topic_config c SET sync_enabled = false
        FROM pg_event_trigger_dropped_objects() d
        WHERE c.sync_enabled AND d.classid = 'pg_class'::regclass AND d.objid = c.sync_table
          AND (d.objsubid = 0 OR d.address_names[3] = c.sync_key)
        RETURNING c.schema_name, c.topic
    LOOP
        RAISE WARNING 'topic: %.% stops syncing, because its base table or its sync key column was dropped',
            r.schema_name, r.topic;
    END LOOP;
    FOR r IN
        SELECT c.schema_name, c.topic FROM pg_event_trigger_dropped_objects() d
        JOIN topic.topic_config c ON c.schema_name = d.schema_name AND c.topic = d.object_name
        WHERE d.classid = 'pg_class'::regclass AND d.objsubid = 0 AND d.object_type = 'table'
    LOOP
        DELETE FROM topic.topic_groups g WHERE g.group_name = '__pg_topics_sync:' || r.schema_name || '.' || r.topic;
        DELETE FROM topic.topic_config c WHERE c.schema_name = r.schema_name AND c.topic = r.topic;
    END LOOP;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'topic: the % event trigger failed on %: %', TG_EVENT, TG_TAG, SQLERRM;
END
$$;

CREATE FUNCTION topic.describe_configs(topic text)
RETURNS TABLE (name text, value text, editable boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
    c topic.topic_config;
BEGIN
    SELECT * INTO q FROM topic.owned_topic(describe_configs.topic);
    SELECT * INTO c FROM topic.topic_config t WHERE t.schema_name = q.schema_name AND t.topic = q.topic_name;
    RETURN QUERY VALUES
        ('retention.ms', (extract(epoch FROM c.retention_interval) * 1000)::bigint::text, true),
        ('cleanup.policy', 'delete', false),
        ('message.timestamp.type', 'LogAppendTime', false),
        ('max.message.bytes', current_setting('pg_topics.max_message_bytes'), false),
        ('pg_topics.min_durability', c.min_durability, true),
        ('pg_topics.replication_factor', CASE c.min_durability WHEN 'replicated'
            THEN topic.sync_copies(current_setting('synchronous_standby_names')) ELSE 1 END::text, false);
END
$$;

CREATE FUNCTION topic.describe_group(group_name text)
RETURNS TABLE (found boolean, state text, protocol_type text, protocol_name text,
               member_id text, client_id text, metadata bytea, assignment bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    g topic.topic_groups;
BEGIN
    SELECT * INTO g FROM topic.topic_groups t WHERE t.group_name = describe_group.group_name;
    IF NOT FOUND OR NOT coalesce(pg_has_role(topic.caller(), to_regrole(quote_ident(g.owner_role)), 'USAGE'), false) THEN
        RETURN QUERY SELECT false, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::bytea, NULL::bytea;
        RETURN;
    END IF;
    RETURN QUERY
    SELECT true, g.state, g.protocol_type, g.protocol_name, m.member_id, m.client_id,
           topic.wire_bytes((SELECT p.value -> 'metadata' FROM jsonb_array_elements(m.protocols) p(value)
                             WHERE p.value ->> 'name' = g.protocol_name)),
           topic.wire_bytes(m.assignment)
    FROM topic.topic_group_members m WHERE m.group_name = g.group_name;
    IF NOT FOUND THEN
        RETURN QUERY SELECT true, g.state, g.protocol_type, g.protocol_name,
                            NULL::text, NULL::text, NULL::bytea, NULL::bytea;
    END IF;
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

-- The share group functions that need the rights of the extension owner come in pairs. The one that every
-- role may call has the C body share_entry. It runs as its caller, so it reads who that is, the
-- current_user at the call, and calls the pair <name>_as with that role as its first argument. The pair is
-- SECURITY DEFINER and no role may call it, because it trusts the role that it is given.
CREATE FUNCTION topic.create_share_group(
    group_name text,
    lock_duration interval DEFAULT '30 seconds',
    delivery_limit int DEFAULT 5,
    backoff interval DEFAULT '10 seconds',
    max_hold interval DEFAULT '7 days'
) RETURNS void
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.create_share_group_as(
    who name,
    group_name text,
    lock_duration interval,
    delivery_limit int,
    backoff interval,
    max_hold interval
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF coalesce(create_share_group_as.group_name, '') !~ '^[^[:cntrl:]]+$'
       OR starts_with(create_share_group_as.group_name, '__pg_topics_sync:') THEN
        RAISE EXCEPTION 'topic.create_share_group: % is not a valid group name', create_share_group_as.group_name
            USING ERRCODE = '22023';
    END IF;
    INSERT INTO topic.share_groups (group_name, owner_role, lock_duration, delivery_limit, backoff, max_hold)
    VALUES (create_share_group_as.group_name, who, create_share_group_as.lock_duration,
            create_share_group_as.delivery_limit, create_share_group_as.backoff, create_share_group_as.max_hold);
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

-- The share group that the name means among those whose owner the role is a member of.
CREATE FUNCTION topic.owned_share_group(who name, group_name text) RETURNS topic.share_groups
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    g topic.share_groups := topic.share_group_pick(owned_share_group.group_name, ARRAY(
        SELECT x FROM topic.share_groups x
        WHERE coalesce(pg_has_role(who, to_regrole(quote_ident(x.owner_role)), 'USAGE'), false)));
BEGIN
    IF g.owner_role IS NOT NULL THEN
        RETURN g;
    END IF;
    IF EXISTS (SELECT FROM topic.share_groups x
               WHERE x.group_name = owned_share_group.group_name
                  OR topic.share_group_name(x.owner_role, x.group_name) = owned_share_group.group_name) THEN
        RAISE EXCEPTION 'topic: GROUP_AUTHORIZATION_FAILED: role % is not a member of the owner of share group %',
            who, owned_share_group.group_name USING ERRCODE = '42501';
    END IF;
    RAISE EXCEPTION 'topic: share group % does not exist', owned_share_group.group_name USING ERRCODE = '42704';
END
$$;

-- The topic, when the role is a member of its owner. It refuses as topic.owned_topic does, which judges
-- topic.caller().
CREATE FUNCTION topic.share_owned_topic(who name, topic text, OUT schema_name text, OUT topic_name text)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    schema_name := split_part(share_owned_topic.topic, '.', 1);
    topic_name := substr(share_owned_topic.topic, length(schema_name) + 2);
    IF NOT EXISTS (SELECT FROM topic.topic_config c
                   WHERE c.schema_name = share_owned_topic.schema_name AND c.topic = topic_name) THEN
        RAISE EXCEPTION 'topic: topic % does not exist', share_owned_topic.topic USING ERRCODE = '42P01';
    END IF;
    IF NOT topic.has_topic_owner(who, schema_name, topic_name) THEN
        RAISE EXCEPTION 'topic: role % is not a member of %, the owner of topic %', who,
            (SELECT pg_get_userbyid(k.relowner) FROM pg_class k
             WHERE k.oid = to_regclass(format('%I.%I', schema_name, topic_name))), share_owned_topic.topic
            USING ERRCODE = '42501';
    END IF;
END
$$;

-- Removes the group with its state and its dead letters on every topic.
CREATE FUNCTION topic.drop_share_group(group_name text) RETURNS void
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.drop_share_group_as(who name, group_name text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    DELETE FROM topic.share_groups g USING topic.owned_share_group($1, $2) o
    WHERE g.owner_role = o.owner_role AND g.group_name = o.group_name
$$;

-- Removes the group's state on one topic, so it no longer holds retention there. Dead letters stay.
-- The next share_acquire on the topic binds the group again, at the oldest record.
CREATE FUNCTION topic.unbind_share_group(topic text, group_name text) RETURNS void
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.unbind_share_group_as(who name, topic text, group_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(unbind_share_group_as.topic, '.', 1);
    t text := substr(unbind_share_group_as.topic, length(s) + 2);
    g topic.share_groups := topic.owned_share_group(who, unbind_share_group_as.group_name);
BEGIN
    DELETE FROM topic.share_positions p
    WHERE p.schema_name = s AND p.topic = t AND p.owner_role = g.owner_role AND p.group_name = g.group_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic.unbind_share_group: share group % is not bound to topic %',
            unbind_share_group_as.group_name, unbind_share_group_as.topic USING ERRCODE = '42704';
    END IF;
END
$$;

CREATE FUNCTION topic.set_share_max_in_flight(group_name text, max_in_flight int) RETURNS void
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.set_share_max_in_flight_as(who name, group_name text, max_in_flight int) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.share_groups g SET max_in_flight = $3
    FROM topic.owned_share_group($1, $2) o WHERE g.owner_role = o.owner_role AND g.group_name = o.group_name
$$;

-- Changes the settings that are not NULL, with the rules of create_share_group. A delivery limit is looked
-- at when a delivery fails, so a record at or over a lower one becomes a dead letter at its next failure.
CREATE FUNCTION topic.set_share_settings(group_name text, lock_duration interval DEFAULT NULL,
                                         delivery_limit int DEFAULT NULL, backoff interval DEFAULT NULL) RETURNS void
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.set_share_settings_as(who name, group_name text, lock_duration interval, delivery_limit int,
                                            backoff interval) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.share_groups g
    SET lock_duration = coalesce($3, g.lock_duration), delivery_limit = coalesce($4, g.delivery_limit),
        backoff = coalesce($5, g.backoff)
    FROM topic.owned_share_group($1, $2) o WHERE g.owner_role = o.owner_role AND g.group_name = o.group_name
$$;

-- NULL sets no limit of the group's own. The max_share_hold of each topic applies too.
CREATE FUNCTION topic.set_share_max_hold(group_name text, max_hold interval) RETURNS void
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.set_share_max_hold_as(who name, group_name text, max_hold interval) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.share_groups g SET max_hold = $3
    FROM topic.owned_share_group($1, $2) o WHERE g.owner_role = o.owner_role AND g.group_name = o.group_name
$$;

-- The longest that any share group holds retention on the topic, the groups of the topic owner too.
-- NULL sets no limit. Only the topic owner sets it.
CREATE FUNCTION topic.set_share_hold_limit(topic text, max_share_hold interval) RETURNS void
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.set_share_hold_limit_as(who name, topic text, max_share_hold interval) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    UPDATE topic.topic_config c SET max_share_hold = $3
    FROM topic.share_owned_topic($1, $2) q WHERE c.schema_name = q.schema_name AND c.topic = q.topic_name
$$;

-- The group, when the role may consume the topic, is a member of the group's owner, and that owner
-- may consume the topic too. The topic owner gives the last with grant_consume and takes it back by
-- revoking it.
CREATE FUNCTION topic.share_access(who name, topic text, group_name text) RETURNS topic.share_groups
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_access.topic, '.', 1);
    t text := substr(share_access.topic, length(s) + 2);
    g topic.share_groups;
BEGIN
    IF NOT EXISTS (SELECT FROM topic.topic_config c WHERE c.schema_name = s AND c.topic = t)
       OR NOT topic.may_consume(who, s, t) THEN
        RAISE EXCEPTION 'topic: role % may not consume topic %', who, share_access.topic
            USING ERRCODE = '42501';
    END IF;
    g := topic.owned_share_group(who, share_access.group_name);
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
LANGUAGE c SET search_path = pg_catalog, pg_temp ROWS 10
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.share_claim_as(who name, topic text, group_name text, member_id text, max_records int)
RETURNS TABLE (band smallint, log_offset bigint, delivery_count int, lock_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_claim_as.topic, '.', 1);
    t text := substr(share_claim_as.topic, length(s) + 2);
    g topic.share_groups := topic.share_access(who, share_claim_as.topic, share_claim_as.group_name);
    taken int;
BEGIN
    IF coalesce(share_claim_as.member_id, '') = '' OR coalesce(share_claim_as.max_records, -1) < 0 THEN
        RAISE EXCEPTION 'topic.share_acquire: member_id must not be empty, and max_records must be 0 or more'
            USING ERRCODE = '22023';
    END IF;
    IF NOT topic.share_bind(s, t, g) THEN
        RETURN;
    END IF;
    PERFORM topic.share_expire(s, t, g);
    RETURN QUERY SELECT * FROM topic.share_retake(s, t, g, share_claim_as.member_id, share_claim_as.max_records);
    GET DIAGNOSTICS taken = ROW_COUNT;
    RETURN QUERY SELECT * FROM topic.share_widen(s, t, g, share_claim_as.member_id, share_claim_as.max_records - taken);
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
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.share_hand_back_as(who name, topic text, group_name text, member_id text, bands smallint[],
                                         offsets bigint[])
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_hand_back_as.topic, '.', 1);
    t text := substr(share_hand_back_as.topic, length(s) + 2);
    g topic.share_groups := topic.share_access(who, share_hand_back_as.topic, share_hand_back_as.group_name);
BEGIN
    PERFORM topic.share_bury_missing(s, t, g, share_hand_back_as.member_id, share_hand_back_as.bands,
                                     share_hand_back_as.offsets);
    UPDATE topic.share_records x
    SET state = 'available', member_id = NULL, lock_until = NULL, delivery_count = x.delivery_count - 1,
        available_at = now() + greatest(g.backoff, interval '1 second')
    FROM unnest(share_hand_back_as.bands, share_hand_back_as.offsets) u(band, log_offset)
    WHERE x.schema_name = s AND x.topic = t AND x.owner_role = g.owner_role AND x.group_name = g.group_name
      AND x.band = u.band AND x.log_offset = u.log_offset AND x.state = 'acquired'
      AND x.member_id = share_hand_back_as.member_id;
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
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.share_ack_as(who name, topic text, group_name text, member_id text, acks jsonb)
RETURNS TABLE (band int, log_offset bigint, kind text, error text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    s text := split_part(share_ack_as.topic, '.', 1);
    t text := substr(share_ack_as.topic, length(s) + 2);
    g topic.share_groups := topic.share_access(who, share_ack_as.topic, share_ack_as.group_name);
    a record;
BEGIN
    FOR a IN SELECT * FROM topic.share_ack_items(share_ack_as.acks) LOOP
        IF NOT topic.share_ack_one(s, t, g, share_ack_as.member_id, a.band, a.log_offset, a.kind, a.wait, a.reason) THEN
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
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.share_release_member_as(who name, group_name text, member_id text) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    held topic.share_groups;
    g topic.share_groups;
    q record;
    released int := 0;
BEGIN
    IF NOT EXISTS (SELECT FROM topic.share_groups x
                   WHERE x.group_name = share_release_member_as.group_name
                      OR topic.share_group_name(x.owner_role, x.group_name) = share_release_member_as.group_name) THEN
        RETURN 0;
    END IF;
    held := topic.owned_share_group(who, share_release_member_as.group_name);
    FOR q IN SELECT DISTINCT x.schema_name, x.topic FROM topic.share_records x
             WHERE x.owner_role = held.owner_role AND x.group_name = held.group_name
               AND x.member_id = share_release_member_as.member_id AND x.state = 'acquired'
             ORDER BY x.schema_name, x.topic LOOP
        BEGIN
            g := topic.share_access(who, q.schema_name || '.' || q.topic,
                                    topic.share_group_name(held.owner_role, held.group_name));
        EXCEPTION WHEN insufficient_privilege THEN
            RAISE WARNING 'topic.share_release_member: %', SQLERRM;
            CONTINUE;
        END;
        released := released + topic.share_release_topic(q.schema_name, q.topic, g, share_release_member_as.member_id);
    END LOOP;
    RETURN released;
END
$$;

-- The group that the name means among those of any owner that have a dead letter on the topic.
CREATE FUNCTION topic.share_dead_group(s text, t text, group_name text) RETURNS topic.share_groups
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT topic.share_group_pick($3, ARRAY(
        SELECT x FROM topic.share_groups x
        WHERE EXISTS (SELECT FROM topic.share_dead y WHERE y.schema_name = $1 AND y.topic = $2
                        AND y.owner_role = x.owner_role AND y.group_name = x.group_name)))
$$;

-- Removes a dead letter and returns it. Owner of the topic only, for a group of any owner.
CREATE FUNCTION topic.share_dead_take(topic text, group_name text, band int, dead_offset bigint)
RETURNS topic.share_dead
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.share_dead_take_as(who name, topic text, group_name text, band int, dead_offset bigint)
RETURNS topic.share_dead
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
    g topic.share_groups;
    d topic.share_dead;
BEGIN
    SELECT * INTO q FROM topic.share_owned_topic(who, share_dead_take_as.topic);
    g := topic.share_dead_group(q.schema_name, q.topic_name, share_dead_take_as.group_name);
    DELETE FROM topic.share_dead x
    WHERE x.schema_name = q.schema_name AND x.topic = q.topic_name AND x.owner_role = g.owner_role
      AND x.group_name = g.group_name AND x.band = share_dead_take_as.band
      AND x.log_offset = share_dead_take_as.dead_offset
    RETURNING x.* INTO d;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'topic.share_requeue: group % has no dead record % in band % of topic %',
            share_dead_take_as.group_name, share_dead_take_as.dead_offset, share_dead_take_as.band,
            share_dead_take_as.topic USING ERRCODE = '42704';
    END IF;
    RETURN d;
END
$$;

-- Deletes dead letters of one band, and returns how many there were. Owner of the topic only, for a group
-- of any owner, as share_requeue.
CREATE FUNCTION topic.share_dead_delete(topic text, group_name text, band int, dead_offsets bigint[]) RETURNS int
LANGUAGE c SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.share_dead_delete_as(who name, topic text, group_name text, band int, dead_offsets bigint[])
RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    q record;
    g topic.share_groups;
    deleted int;
BEGIN
    SELECT * INTO q FROM topic.share_owned_topic(who, share_dead_delete_as.topic);
    g := topic.share_dead_group(q.schema_name, q.topic_name, share_dead_delete_as.group_name);
    DELETE FROM topic.share_dead x
    WHERE x.schema_name = q.schema_name AND x.topic = q.topic_name AND x.owner_role = g.owner_role
      AND x.group_name = g.group_name AND x.band = share_dead_delete_as.band
      AND x.log_offset = ANY (share_dead_delete_as.dead_offsets);
    GET DIAGNOSTICS deleted = ROW_COUNT;
    RETURN deleted;
END
$$;

-- Deletes up to max_rows dead letters of one topic that are older than its retention, and returns how
-- many. The partition worker calls it, each batch in a transaction of its own. A letter that a requeue or
-- a delete holds is left for the next time.
CREATE FUNCTION topic.share_dead_expire(schema_name text, topic text, max_rows int DEFAULT 1000) RETURNS int
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    keep interval := (SELECT c.retention_interval FROM topic.topic_config c
                      WHERE c.schema_name = share_dead_expire.schema_name AND c.topic = share_dead_expire.topic);
    deleted int;
BEGIN
    DELETE FROM topic.share_dead x WHERE x.ctid = ANY (ARRAY(
        SELECT y.ctid FROM topic.share_dead y
        WHERE y.schema_name = share_dead_expire.schema_name AND y.topic = share_dead_expire.topic
          AND y.archived_at < now() - keep
        ORDER BY y.archived_at LIMIT max_rows FOR UPDATE SKIP LOCKED));
    GET DIAGNOSTICS deleted = ROW_COUNT;
    RETURN deleted;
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
LANGUAGE c STABLE SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'share_entry';

CREATE FUNCTION topic.share_lag_counts_as(who name, topic text, group_name text,
    OUT available bigint, OUT acquired bigint, OUT delayed bigint, OUT dead bigint,
    OUT bands smallint[], OUT offsets bigint[])
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s text := split_part(share_lag_counts_as.topic, '.', 1);
    t text := substr(share_lag_counts_as.topic, length(s) + 2);
    g topic.share_groups := topic.share_access(who, share_lag_counts_as.topic, share_lag_counts_as.group_name);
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

CREATE VIEW topic.stamp_backlog AS
    SELECT schema_name, topic, backlog_age, stamped_at FROM topic.topic_config;

CREATE VIEW topic.oldest_xact AS
    SELECT min(xact_start) AS xact_start, now() - min(xact_start) AS age
    FROM pg_catalog.pg_stat_activity WHERE xact_start IS NOT NULL;

CREATE VIEW topic.detach_waiting AS
    SELECT c.schema_name, c.topic, c.detaching::text AS detaching,
           coalesce(h.inhdetachpending, false) AS pending,
           EXISTS (SELECT FROM pg_catalog.pg_stat_activity a
                   WHERE a.backend_type = 'pg_topics partition' AND a.wait_event_type = 'Lock'
                     AND a.query ILIKE '%DETACH PARTITION%') AS worker_waiting
    FROM topic.topic_config c
    LEFT JOIN pg_catalog.pg_inherits h ON h.inhrelid = c.detaching
    WHERE c.detaching IS NOT NULL;

CREATE VIEW topic.write_partition_dead_tuples AS
    SELECT c.schema_name, c.topic, s.relname AS partition, s.n_dead_tup
    FROM topic.topic_config c
    JOIN pg_catalog.pg_stat_user_tables s
      ON s.schemaname = c.schema_name
     AND s.relname = c.topic || '_p' || to_char(
             date_bin(c.partition_interval, now(), timestamptz '2000-01-01 00:00:00+00') AT TIME ZONE 'UTC',
             'YYYYMMDDHH24MISS');

CREATE VIEW topic.partition_headroom AS
    SELECT c.schema_name, c.topic, max(b.upper) - now() AS headroom
    FROM topic.topic_config c
    JOIN pg_catalog.pg_inherits h
      ON h.inhparent = to_regclass(format('%I.%I', c.schema_name, c.topic))
    JOIN pg_catalog.pg_class k ON k.oid = h.inhrelid
    CROSS JOIN LATERAL topic.partition_upper(pg_get_expr(k.relpartbound, k.oid)) b(upper)
    GROUP BY c.schema_name, c.topic;

CREATE VIEW topic.worker_headroom AS
    SELECT current_setting('max_worker_processes')::int - count(*) AS headroom
    FROM pg_catalog.pg_stat_activity
    WHERE backend_type NOT IN ('client backend', 'walsender', 'background writer', 'checkpointer',
                                'walwriter', 'archiver', 'startup', 'walreceiver', 'walsummarizer',
                                'autovacuum launcher', 'autovacuum worker', 'slotsync worker');

CREATE VIEW topic.listener_status AS
    SELECT datname, pid, query FROM pg_catalog.pg_stat_activity WHERE backend_type = 'pg_topics listener';

CREATE VIEW topic.group_expiry AS
    SELECT group_name, expired_members FROM topic.topic_groups;

CREATE FUNCTION topic.error_rows() RETURNS TABLE (schema_name text, topic text, rows bigint, recent bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    c record;
BEGIN
    FOR c IN SELECT t.schema_name, t.topic FROM topic.topic_config t WHERE t.sync_table IS NOT NULL LOOP
        CONTINUE WHEN to_regclass(format('%I.%I', c.schema_name, c.topic || 'e')) IS NULL;
        RETURN QUERY EXECUTE format(
            'SELECT %L::text, %L::text, count(*), count(*) FILTER (WHERE failed_at > now() - interval ''1 hour'')
             FROM %I.%I',
            c.schema_name, c.topic, c.schema_name, c.topic || 'e');
    END LOOP;
END
$$;

CREATE VIEW topic.producer_rows AS
    SELECT schema_name, topic, count(*) AS rows FROM topic.topic_producers GROUP BY schema_name, topic;

CREATE VIEW topic.syncrep_waiters AS
    SELECT pid, usename, query FROM pg_catalog.pg_stat_activity WHERE wait_event = 'SyncRep';

CREATE VIEW topic.sync_lag AS
    SELECT o.schema_name, o.topic, o.band, p.next_offset - o.committed_offset AS lag
    FROM topic.topic_offsets o
    JOIN topic.topic_band_position p
      ON p.schema_name = o.schema_name AND p.topic = o.topic AND p.band = o.band
    WHERE o.group_name = '__pg_topics_sync:' || o.schema_name || '.' || o.topic;

CREATE VIEW topic.consumer_lag AS
    SELECT o.schema_name, o.topic, o.group_name, o.band, p.next_offset - o.committed_offset AS lag
    FROM topic.topic_offsets o
    JOIN topic.topic_band_position p
      ON p.schema_name = o.schema_name AND p.topic = o.topic AND p.band = o.band;

CREATE FUNCTION topic.duplicate_offsets()
RETURNS TABLE (schema_name text, topic text, band smallint, log_offset bigint, copies bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    c record;
BEGIN
    FOR c IN SELECT t.schema_name, t.topic FROM topic.topic_config t LOOP
        CONTINUE WHEN to_regclass(format('%I.%I', c.schema_name, c.topic)) IS NULL;
        RETURN QUERY
        SELECT c.schema_name, c.topic, d.band, d.log_offset, d.copies
        FROM topic.check_duplicates(c.schema_name, c.topic, false) d;
    END LOOP;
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

GRANT USAGE ON SCHEMA topic TO PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA topic FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('topic.topic_config', '');
SELECT pg_catalog.pg_extension_config_dump('topic.topic_band_position', '');
SELECT pg_catalog.pg_extension_config_dump('topic.topic_groups', '');
SELECT pg_catalog.pg_extension_config_dump('topic.topic_group_members', '');
SELECT pg_catalog.pg_extension_config_dump('topic.topic_offsets', '');
SELECT pg_catalog.pg_extension_config_dump('topic.topic_producers', '');
SELECT pg_catalog.pg_extension_config_dump('topic.producer_id_seq', '');
SELECT pg_catalog.pg_extension_config_dump('topic.producer_ids', '');
GRANT SELECT ON topic.topic_groups, topic.topic_group_members, topic.topic_offsets TO PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.stamp_topic(text, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.raise_synchronous_commit(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.retention_check(oid) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.retention_floor(text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.owner_ddl(oid, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.ensure_partitions(text, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.retention_next(text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.reap() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.check_duplicates(text, text, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.sync_topic(text, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.sync_base_owner(regclass, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.ensure_tombstone_table(text, text, regclass, text, name, boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.sync_tombstone_floor(text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.owned_topic(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.group_rebalance(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.expire_members(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.group_protocol(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.group_enter(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.expire_groups() FROM PUBLIC;
GRANT SELECT ON topic.stamp_backlog, topic.oldest_xact, topic.detach_waiting, topic.write_partition_dead_tuples,
    topic.partition_headroom, topic.worker_headroom, topic.listener_status, topic.group_expiry,
    topic.producer_rows, topic.syncrep_waiters, topic.sync_lag, topic.consumer_lag TO pg_monitor;
REVOKE EXECUTE ON FUNCTION topic.error_rows() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.duplicate_offsets() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.health() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION topic.error_rows(), topic.duplicate_offsets(), topic.health() TO pg_monitor;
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
REVOKE EXECUTE ON FUNCTION topic.owned_share_group(name, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_owned_topic(name, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_access(name, text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_dead_group(text, text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_dead_expire(text, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.create_share_group_as(name, text, interval, int, interval, interval) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.drop_share_group_as(name, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.unbind_share_group_as(name, text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.set_share_max_in_flight_as(name, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.set_share_settings_as(name, text, interval, int, interval) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.set_share_max_hold_as(name, text, interval) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.set_share_hold_limit_as(name, text, interval) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_claim_as(name, text, text, text, int) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_hand_back_as(name, text, text, text, smallint[], bigint[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_ack_as(name, text, text, text, jsonb) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_release_member_as(name, text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_dead_take_as(name, text, text, int, bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_dead_delete_as(name, text, text, int, bigint[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION topic.share_lag_counts_as(name, text, text) FROM PUBLIC;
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
CREATE EVENT TRIGGER pg_topics_ddl_end ON ddl_command_end EXECUTE FUNCTION topic.ddl_end();
CREATE EVENT TRIGGER pg_topics_sql_drop ON sql_drop EXECUTE FUNCTION topic.sql_drop();
