-- pg_net grants everything on its tables to PUBLIC. Only their owner adds triggers to them.
-- See 20261230120400_extension_table_triggers.sql.
revoke trigger on table net.http_request_queue, net._http_response from public cascade;
