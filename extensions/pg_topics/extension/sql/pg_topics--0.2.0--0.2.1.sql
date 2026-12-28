/* pg_topics 0.2.0 -> 0.2.1
 *
 * The share group functions judge the caller by current_user at the call, where 0.2.0 used the role
 * that SET ROLE or the login gave. So a SECURITY DEFINER function acts with the rights of its owner.
 *
 * It adds topic.set_share_settings and topic.share_dead_delete. The partition worker now deletes the
 * dead letters of a topic that are older than its retention, so copy the older ones that you want to
 * keep before the update.
 *
 * The functions that 0.2.0 has keep their grants. The stamper of 0.2.1 runs this update itself after the
 * restart, unless pg_topics.auto_upgrade is off. Until it has run, the partition worker deletes no dead
 * letters.
 */

-- The letters of a topic that are past its retention.
CREATE INDEX share_dead_archived ON topic.share_dead (schema_name, topic, archived_at);

DROP FUNCTION topic.share_access(text, text);
DROP FUNCTION topic.owned_share_group(text);
DROP FUNCTION topic.caller_is_member(name);

-- The share group functions that need the rights of the extension owner come in pairs. The one that every
-- role may call has the C body share_entry. It runs as its caller, so it reads who that is, the
-- current_user at the call, and calls the pair <name>_as with that role as its first argument. The pair is
-- SECURITY DEFINER and no role may call it, because it trusts the role that it is given.
CREATE OR REPLACE FUNCTION topic.create_share_group(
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
CREATE OR REPLACE FUNCTION topic.drop_share_group(group_name text) RETURNS void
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
CREATE OR REPLACE FUNCTION topic.unbind_share_group(topic text, group_name text) RETURNS void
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

CREATE OR REPLACE FUNCTION topic.set_share_max_in_flight(group_name text, max_in_flight int) RETURNS void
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
CREATE OR REPLACE FUNCTION topic.set_share_max_hold(group_name text, max_hold interval) RETURNS void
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
CREATE OR REPLACE FUNCTION topic.set_share_hold_limit(topic text, max_share_hold interval) RETURNS void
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

-- Takes records for a member and locks them. share_acquire calls it and reads the payloads as the
-- caller, so no tenant table is read with the rights of the extension owner.
CREATE OR REPLACE FUNCTION topic.share_claim(topic text, group_name text, member_id text, max_records int)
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

-- Takes back records that a member claimed and whose payload it cannot read. One whose row is gone
-- becomes a dead letter. One that row level security hides is given back without counting the delivery.
CREATE OR REPLACE FUNCTION topic.share_hand_back(topic text, group_name text, member_id text, bands smallint[], offsets bigint[])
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

CREATE OR REPLACE FUNCTION topic.share_ack(topic text, group_name text, member_id text, acks jsonb)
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

-- A worker that shuts down cleanly gives back what it holds, with no backoff. A topic it may no longer
-- use is passed over with a warning, and its records return when their locks run out.
CREATE OR REPLACE FUNCTION topic.share_release_member(group_name text, member_id text) RETURNS int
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
CREATE OR REPLACE FUNCTION topic.share_dead_take(topic text, group_name text, band int, dead_offset bigint)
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

CREATE OR REPLACE FUNCTION topic.share_lag_counts(topic text, group_name text,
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
