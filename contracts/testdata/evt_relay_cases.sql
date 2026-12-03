\set ON_ERROR_STOP on

BEGIN;

DO $$
DECLARE
    cursor_rows bigint := (SELECT count(*) FROM jammy.consumer_cursor);
    row_xid xid8;
BEGIN
    INSERT INTO jammy.evt_relay_cursor (relay, source_table, last_xid)
    VALUES ('fixture-relay', 'instructions', '0'::xid8)
    RETURNING jammy.evt_xid8(xmin) INTO row_xid;

    ASSERT row_xid = pg_current_xact_id(),
        format('evt_xid8(xmin) = %s, want current xact %s', row_xid, pg_current_xact_id());

    ASSERT jammy.evt_xid8('5'::xid) = '5'::xid8,
        format('evt_xid8(5) = %s, want 5 in epoch 0', jammy.evt_xid8('5'::xid));

    ASSERT jammy.evt_ts('2026-12-03 01:02:03.456789+00') = '2026-12-03T01:02:03.456789Z',
        format('evt_ts = %s', jammy.evt_ts('2026-12-03 01:02:03.456789+00'));

    BEGIN
        INSERT INTO jammy.evt_relay_cursor (relay, source_table, last_xid)
        VALUES ('fixture-relay', 'raw_events', '0'::xid8);

        RAISE EXCEPTION 'evt_relay_cursor must reject source_table raw_events';
    EXCEPTION WHEN check_violation THEN
        NULL;
    END;

    ASSERT (SELECT count(*) FROM jammy.consumer_cursor) = cursor_rows,
        'evt relay cases must not write jammy.consumer_cursor';
END;
$$;

ROLLBACK;
