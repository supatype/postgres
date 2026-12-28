# Use pg_topics from SQL

A SQL user can do everything a Kafka client can do. The functions are in the
schema `topic`. A SQL publish joins your own transaction, so it commits
with your other writes or not at all. You need no outbox table.

The examples use the topic `shop.orders_q` with 4 bands. A band is what
Kafka calls a partition.

## Publish

```sql
SELECT topic.publish('shop.orders_q', '{"order_id": 1, "status": "new"}', key => 'customer-42');
```

| Parameter | Meaning |
|---|---|
| `topic` | The topic, `schema.table_q` |
| `value` | A `jsonb` value. NULL makes a tombstone. |
| `key` | Optional. Text of 40 characters or fewer. Records with the same key go to the same band, and keep their order. |
| `headers` | Optional. A JSON array of headers, see [Headers](#headers). |
| `not_before` | Optional. A future time delays the record, see [Delayed publish](#delayed-publish). |

A record with a key goes to the band that Kafka's own partitioner picks for
that key. A Java producer and `topic.publish` put the same key on the same
band. A record with no key goes to the next band in order. Each connection keeps
its own count.

The caller needs publish rights on the topic. See
[Permissions](configuration.md#permissions).

### Publish in your own transaction

```sql
BEGIN;
UPDATE shop.stock SET count = count - 1 WHERE sku = 'A-100';
SELECT topic.publish('shop.orders_q', '{"order_id": 2, "sku": "A-100"}', key => 'customer-42');
COMMIT;
```

Consumers see the record only after the `COMMIT`. A `ROLLBACK` removes the record.

The commit waits for the topic's durability tier. On a `durable` topic it
waits for the disk flush, even if your session sets `synchronous_commit`
lower.

### Many records in one statement

```sql
SELECT topic.publish('shop.orders_q', jsonb_build_object('order_id', i), key => 'customer-' || (i % 100))
FROM generate_series(1, 1000) i;
```

A role with publish rights can also insert into the queue table directly.
You then give the band yourself:

```sql
INSERT INTO shop.orders_q (band, key, value)
SELECT topic.band_for('customer-' || (i % 100), 4), 'customer-' || (i % 100), jsonb_build_object('order_id', i)
FROM generate_series(1, 1000) i;
```

`topic.band_for(key, band_count)` gives the band that Kafka's partitioner
picks. An insert must not set `log_offset`, `published_by`, `xact` or a
future `published_at`. A trigger refuses such a row.

### The order of offsets

A record gets its offset a short time after the commit, from the stamper
worker. The stamper gives offsets only to committed records, so offsets
follow commit order as the stamper sees it. When one stamper pass sees
several committed transactions, the one that first wrote to the topic gets
the lower offsets. The records of one transaction get offsets next to each
other in each band.

Warning: a transaction can publish, then read records that another
transaction committed, then publish again. Its last records can get offsets
below those records. To avoid this, do not publish before a read in the same
transaction.

## Read

```sql
SELECT * FROM topic.fetch('shop.orders_q', band => 0, from_offset => 0, max_rows => 500);
```

It returns `log_offset`, `key`, `value`, `headers` and `published_at`, in
offset order, for records that already have an offset.

| Parameter | Meaning |
|---|---|
| `band` | The band to read |
| `from_offset` | The first offset to return |
| `max_rows` | At most this many rows. Default 500. |
| `filter` | Optional `jsonb`. Returns only records whose value contains it, as with the `@>` operator. |

A `from_offset` below the oldest offset that retention kept raises an error
with SQLSTATE `PT001`. The caller needs read rights on the topic.

### Offsets of each band

```sql
SELECT * FROM topic.band_offsets('shop.orders_q');
```

It returns `band`, `oldest_offset` and `next_offset` for each band.
`next_offset` is the offset that the next record gets.

### Find an offset by time

```sql
SELECT topic.offset_for_time('shop.orders_q', 0, now() - interval '1 hour');
```

It returns the first offset in band 0 published at or after that time, or
NULL.

### Filter on the server

```sql
SELECT * FROM topic.fetch('shop.orders_q', 0, 0, 500, filter => '{"status": "paid"}');
```

This is an equality match on fields. It does not do ranges. For a large
topic, add a GIN index on `value`:

```sql
CREATE INDEX ON shop.orders_q USING gin (value jsonb_path_ops);
```

### Read on a standby

`topic.fetch` and `topic.band_offsets` work on a streaming standby, for a
normal role. Commit only offsets that you read and processed from that
standby. Do not take an end offset from the primary and commit it because
the standby returned no rows.

## Keep a position

A SQL reader can keep its position without a Kafka group join.
Commit with generation `-1`:

```sql
SELECT topic.commit_offset('shop.orders_q', 'shop.shipper', 0, 10, -1);
SELECT topic.fetch_offset('shop.orders_q', 'shop.shipper', 0);
```

The committed offset is the next offset to read, as in Kafka. `commit_offset`
returns `NONE` on success, or a Kafka error name such as
`TOPIC_AUTHORIZATION_FAILED`. `fetch_offset` returns NULL when the group has
no offset for that band.

A commit with generation `-1` works only while the group has no members.
It can also move the offset back.

### Process and commit in one transaction

Put your work and the commit in one transaction. A crash then keeps both
or loses both, so your work handles each record once:

```sql
WITH batch AS (SELECT * FROM topic.fetch('shop.orders_q', 0, 10, 500)),
     work AS (INSERT INTO shop.shipments (order_id)
              SELECT (value->>'order_id')::bigint FROM batch)
SELECT topic.commit_offset('shop.orders_q', 'shop.shipper', 0, max(log_offset) + 1, -1)
FROM batch HAVING count(*) > 0;
```

One statement is one transaction, so the insert and the commit succeed or
fail together. The statement reads the batch once, so the commit matches
the rows that it processed.

This works only when the work writes to the same database.

### Wait for new records

The stamper sends a notification on the channel `pg_topics_stamped` each
time it gives out offsets. The payload is the topic name:

```sql
LISTEN pg_topics_stamped;
```

Wait for a notification with the payload `shop.orders_q`, then call
`topic.fetch` again.

## Join a group with Kafka members

A SQL reader can be a full member of a Kafka consumer group. These
functions do the same work as the Kafka requests with the same names:

| Function | Kafka request |
|---|---|
| `topic.group_join(group_name, member_id, client_id, session_ms, rebalance_ms, protocol_type, protocols)` | `JoinGroup` |
| `topic.group_sync(group_name, member_id, generation, assignments)` | `SyncGroup` |
| `topic.group_heartbeat(group_name, member_id, generation)` | `Heartbeat` |
| `topic.group_leave(group_name, member_id)` | `LeaveGroup` |
| `topic.commit_offset(topic, group_name, band, offset, generation)` | `OffsetCommit` |
| `topic.fetch_offset(topic, group_name, band)` | `OffsetFetch` |
| `topic.delete_group(group_name)` | `DeleteGroups` |

The first `group_join` with an empty `member_id` returns the error
`MEMBER_ID_REQUIRED` and a new `member_id`. Call `group_join` again with
that `member_id`:

```sql
SELECT * FROM topic.group_join('shop.shipper', '', 'client-1', 30000, 5000,
    'consumer', '[{"name": "range"}]');
```

The leader gets the member list and sends each member's bands in
`group_sync`. Each member then calls `group_heartbeat` more often than
`session_ms`.

Warning: a group can mix Kafka and SQL members only when every SQL member
sends the metadata of the Kafka consumer protocol in `protocols`, as a base64
string. Without it, a Kafka leader gives the SQL member no bands.

## Share groups

A share group is a job queue on a topic. Many members read the same band at
once, and each record is acknowledged on its own. It follows the share groups
of Apache Kafka (KIP-932). An ordinary group and a share group can read the
same topic, so one stored event can feed both history and jobs.

Order is not promised. A topic that needs order uses an ordinary group.
Delivery is at least once.

### Create a group

```sql
-- The topic owner lets the role consume the topic.
SELECT topic.grant_consume('shop.orders_q', 'shop_mail');
GRANT shop_mail TO mail_worker;

-- A member creates the group as that role.
SET ROLE shop_mail;
SELECT topic.create_share_group('mailer',
    lock_duration => '30 seconds', delivery_limit => 5, backoff => '10 seconds',
    max_hold => '7 days');
```

The role that creates the group owns it. A name cannot hold control
characters.

Change the settings of a group in place with `set_share_settings`. A setting
that you leave out, or give as NULL, keeps its value. The rules are those of
`create_share_group`:

```sql
SELECT topic.set_share_settings('mailer', lock_duration => '1 minute', delivery_limit => 3);
```

The new values apply from then on. A record that a member already holds keeps
its `lock_until` until the member renews it. The group looks at
`delivery_limit` when a delivery fails, so a lower limit moves nothing by
itself:

- A record that a member holds, at or over the new limit, becomes a dead letter
  if this delivery fails. It is done if the member accepts it.
- A record that waits for its next delivery, at or over the new limit, is given
  once more. It becomes a dead letter if that delivery fails.

### Who can use a group

To use a group on a topic (`share_acquire`, `share_ack`,
`share_release_member` and `share_lag`), all of these must hold:

- The caller is a member of the role that owns the group. Without this the
  call fails with `GROUP_AUTHORIZATION_FAILED`.
- The role that owns the group may consume the topic: it has `SELECT` on the
  queue table, for example from `topic.grant_consume`. It does not need any
  right of the topic owner.
- The caller has `SELECT` on the topic. A member that inherits the rights of
  the group's owner has it.

The topic owner takes a group off a topic by revoking `SELECT` from the
group's owner. The group then gets no records, and holds no retention. Its
state stays. If the right comes back, the records it held whose rows retention
dropped in the meantime become dead letters with the reason `missing`.

A role that may consume a topic can create a share group on it, and so can
hold its retention. The topic owner limits how long with `max_share_hold`, see
[Retention](#retention).

The caller is `current_user` at the call, as for a table privilege. So a
`SECURITY DEFINER` function that calls the share group functions acts with the
rights of its owner, and you can give a role such a function in place of rights
on the group. This holds for every share group function, also those that create,
change and drop a group. A group that such a function creates belongs to the
function's owner. The other functions of the schema `topic`, such as
`set_retention`, judge the role that the session took with `SET ROLE` or
logged in as.

```sql
CREATE FUNCTION shop.next_mail(member text) RETURNS TABLE (log_offset bigint, value jsonb)
LANGUAGE sql SECURITY DEFINER SET search_path = ''
AS $$ SELECT r.log_offset, r.value FROM topic.share_acquire('shop.orders_q', 'mailer', member, 1) r $$;
ALTER FUNCTION shop.next_mail(text) OWNER TO shop_mail;
```

Warning: such a function must check for itself who may call it.

### Group names

Each owner has its own names, so two roles can each have a group `mailer`.
Every function takes the name alone and looks among the groups whose owner the
caller is a member of. When more than one of them has that name, the call
fails and lists the qualified names. A qualified name is the owner, a dot and
the group name: `shop_mail.mailer`. An owner that needs quotes as an SQL
identifier is quoted in it: `"Shop-Mail".mailer`. A qualified name wins over
a bare name that reads the same.

The owner of a topic can name the group of any role in `share_requeue` and
`share_dead_delete`.

| Setting | Default | Meaning |
|---|---|---|
| `lock_duration` | 30 seconds | How long a member holds a record. Change it with `topic.set_share_settings`. |
| `delivery_limit` | 5 | Deliveries before a record becomes a dead letter. Change it with `topic.set_share_settings`. |
| `backoff` | 10 seconds | The wait before a released record is given again. Change it with `topic.set_share_settings`. |
| `max_in_flight` | 2,000 | Unfinished records on each band, from 1 to 10,000. Change it with `topic.set_share_max_in_flight(group, n)`. |
| `max_hold` | 7 days | How long an unfinished record holds retention. NULL sets no limit of the group's own. The topic's `max_share_hold` applies too. Change it with `topic.set_share_max_hold(group, max_hold)`. |

Only a member of the group's owner can change these settings.

### Unbind and drop a group

```sql
SELECT topic.unbind_share_group('shop.orders_q', 'mailer');
SELECT topic.drop_share_group('mailer');
```

`unbind_share_group` removes the group's state on one topic, so it no longer
holds retention there. Its dead letters stay. Stop the members first: the next
`share_acquire` on the topic binds the group again, at the oldest record.

`drop_share_group` removes the group with its state and its dead letters on
every topic. Requeue or copy the dead letters you want to keep before you drop
it. Only a member of the group's owner can do either.

A group starts on a topic at the oldest record the topic still has, the first
time a member calls `share_acquire` on it. Until then, retention does not
wait for the group. To bind a group to a new topic at once, call
`share_acquire` with `max_records => 0`.

### Take and acknowledge records

```sql
SELECT * FROM topic.share_acquire('shop.orders_q', 'mailer', 'worker-1', max_records => 10);
```

It returns `band`, `log_offset`, `delivery_count`, `key`, `value`, `headers`,
`published_at` and `lock_until`. The member holds each record until
`lock_until`. A record that is not acknowledged by then is given to the next
member that asks. `share_acquire` never waits for another transaction, so it
skips a band that another member is using. An empty result means that nothing
is free for this member now: wait, then ask again.

Run `share_acquire` in a transaction of its own. While a transaction that took
new records from a band is open, other members cannot take new records from
that band. An acquire that took none blocks no one.

When a record's row is no longer in the topic, for example because the owner
deleted it, `share_acquire` does not return it. The record becomes a dead
letter with the reason `missing` and no payload, and the delivery is not
counted.

When row level security hides the row from the member, the row is still there.
`share_acquire` then gives the record back after the group's `backoff`, and
does not count the delivery. It also does this while retention is detaching a
partition of the topic. A hidden record stays unfinished until the share hold
runs out or `unbind_share_group` removes it. A row that the topic owner cannot see either,
because the table forces row level security on its owner, counts as missing.

```sql
SELECT * FROM topic.share_ack('shop.orders_q', 'mailer', 'worker-1',
    '[{"band": 0, "offset": 41, "kind": "accept"},
      {"band": 0, "offset": 42, "kind": "release", "after": "1 minute"},
      {"band": 1, "offset": 7, "kind": "reject", "reason": "no such customer"}]');
```

| Kind | Effect |
|---|---|
| `accept` | The record is done. |
| `release` | The record is given again after `after`. The default is the group's `backoff`, doubled for each earlier delivery, at most 1 day, or `backoff` when that is longer. |
| `reject` | The record becomes a dead letter at once, with `reason`. |
| `renew` | The lock runs for another `lock_duration`. |

`share_ack` returns the acknowledgements it could not apply: records this
member does not hold, for example because the lock ran out.

`share_ack` joins your transaction. Do the work in this database and
acknowledge in one commit. An open acknowledgement does not keep other members
off the band.

A worker that shuts down gives back what it holds with
`topic.share_release_member('mailer', 'worker-1')`. These records are
ready at once. A topic that the role can no longer use is passed over with a
warning.

### Dead letters

A record that is released or whose lock runs out on its `delivery_limit`th
delivery is copied to `topic.share_dead` with the reason
`delivery limit reached`. The copy stays when retention drops the record.
The owner of the topic reads it. So does a member of the group's owner, while
that owner may consume the topic. A dead letter is a copy made as the topic
owner, so row level security cannot filter it. A member that row level security
on the queue table applies to therefore reads no dead letters.

```sql
SELECT * FROM topic.share_dead WHERE group_name = 'mailer';
SELECT topic.share_requeue('shop.orders_q', 'mailer', 1, 7);
SELECT topic.share_dead_delete('shop.orders_q', 'mailer', 1, ARRAY[8, 9]);
```

`share_requeue` publishes the record again, as a new record with the same key,
value, headers and band, and removes the dead letter. Every group on the topic
reads the new record. Only the owner of the topic can requeue. A dead letter
whose row was already gone has no payload, and `share_requeue` refuses it.

`share_dead_delete` deletes dead letters of one band, and returns how many it
deleted. An offset with no dead letter is passed over, and so is a group that
has none on the topic. Only the owner of the topic can delete them.

A dead letter is kept for the topic's `retention`, counted from
`archived_at`, the time it became one. After that the partition worker deletes
it. It looks about every 10 seconds, and deletes at most 10,000 of each topic
at a time, in transactions of 1,000. Copy the dead letters that you want to
keep for longer.

### Drop a topic

`topic.drop_topic`, or a `DROP TABLE` of the queue table, removes in the same
transaction everything that share groups and delayed publish keep for the topic:

| Rows | After the drop |
|---|---|
| `topic.share_dead` | Deleted, for every group. Copy or requeue the ones you want to keep first. |
| `topic.scheduled`, `topic.scheduled_failed` | Deleted. A delayed publish that was not due yet is never published. |
| `topic.share_positions`, `topic.share_records` | Deleted, so no group is bound to the topic. A member that still holds a record cannot acknowledge it. |
| `topic.share_groups` | Kept, with its settings and its state on other topics. Drop a group that you no longer need with `topic.drop_share_group`. |

A topic made again with the same name starts empty, at offset 0, and an old
group binds to it like a new one.

### Delayed publish

```sql
SELECT topic.publish('shop.orders_q', '{"order_id": 3}', not_before => now() + interval '1 hour');
```

A record with a future `not_before` waits in `topic.scheduled`. The stamper
moves it into the topic when it is due, usually within 50 ms when few rows are
due. Until then no reader sees it. The delay is not part of the Kafka protocol.

The record is inserted as the role that published it, kept in `published_by`.
So the rights, row level security policies and triggers of the queue table
apply to that role at the time of the move, as they do for an immediate
publish. A trigger sees it as `current_user`. Deferred constraint triggers
cannot run in that insert.

A delayed publish is refused while a publish to the topic would be refused,
see [Backlog limit](configuration.md#backlog-limit). For the same reason the
stamper moves no due rows of a topic while the topic is in that state.

`topic.publish` returns nothing. The publisher and the owner of the topic find
the `id` of a waiting record in `topic.scheduled`, and can cancel it:

```sql
SELECT id, not_before, value FROM topic.scheduled WHERE topic = 'orders_q';
SELECT topic.cancel_scheduled(42);
```

`cancel_scheduled` returns false when there is no such record, or the caller
may not cancel it.

A record that cannot be inserted, for example because the publisher lost the
right to publish or a constraint of the queue table refuses it, moves to
`topic.scheduled_failed` with the error. The other records of the topic still
move. `cancel_scheduled` also removes a failed record. An error that can pass
by itself, such as a lock timeout or a full disk, leaves the record in
`topic.scheduled`, and the stamper tries again.

### Retention

Retention keeps a partition while a share group has an unfinished record in
it. `topic.health()` then shows the group, the count, and when retention wins,
in `retention_held`. Finish or reject the records, and the partition is
dropped within about a minute. Ordinary groups do not hold retention.

The hold of a group on a topic is the lower of two limits: the group's
`max_hold` and the topic's `max_share_hold`. NULL sets no limit on either side,
so a group holds for good only when both are NULL. `max_share_hold` is 7 days
on a new topic. Only the owner of the topic changes it, and it binds the
owner's own groups too:

```sql
SELECT topic.set_share_hold_limit('shop.orders_q', '1 day');
```

The hold is counted from the time retention could first have dropped the
partition. After that, the group's unfinished records in the
partition become dead letters with the reason `retention`, and the partition
is dropped. The partition worker moves up to 10,000 records of each band
about every 10 seconds. `share_expired` in `health()` counts those dead
letters.

A change of `max_share_hold` applies within about a minute, to records that
are already held too.

Warning: a shorter `set_retention` or `set_share_hold_limit` moves that time
earlier, so records can become dead letters at once.

### Watch a group

```sql
SELECT * FROM topic.share_lag('shop.orders_q', 'mailer');
```

It returns `available`, `acquired`, `delayed` (delayed publishes of the topic
that are not due), `dead` and `oldest_available_age`. A released record that
waits for its backoff counts as available. The view `topic.share_backlog`
gives the counts per band to `pg_monitor`.

## Headers

Headers are a JSON array, in record order. A name can occur many
times:

```json
[{"key": "trace", "value": "abc"}, {"key": "bin", "value_base64": "/wAB"}, {"key": "n", "value": null}]
```

- A value that is valid UTF-8 is text in `value`.
- Any other value is standard base64 in `value_base64`.
- A null value is `"value": null`.

Give `publish` headers in the same format. A Kafka consumer then gets the
same bytes.

## Other functions

| Function | Use |
|---|---|
| `topic.create_topic`, `topic.drop_topic` | Create and drop a topic, see [Configure](configuration.md#topics) |
| `topic.set_retention`, `topic.set_durability`, `topic.set_backlog_limit`, `topic.set_share_hold_limit` | Change a topic |
| `topic.grant_publish`, `topic.grant_consume` | Give rights |
| `topic.attach`, `topic.create_table_topic`, `topic.set_sync`, `topic.set_sync_enabled`, `topic.retry_errors` | The table sync, see [Configure](configuration.md#keep-a-table-in-sync-with-a-topic) |
| `topic.describe_configs(topic)` | The Kafka configs of a topic |
| `topic.describe_group(group_name)` | The members of a group |
| `topic.create_share_group`, `topic.share_acquire`, `topic.share_ack`, `topic.share_lag` | A job queue on a topic, see [Share groups](#share-groups) |
| `topic.set_share_settings`, `topic.set_share_max_in_flight`, `topic.set_share_max_hold`, `topic.unbind_share_group`, `topic.drop_share_group` | Manage a share group |
| `topic.share_requeue`, `topic.share_dead_delete` | Send dead letters again, or delete them |
| `topic.health()` and the monitoring views | See [Operate](operations.md) |
