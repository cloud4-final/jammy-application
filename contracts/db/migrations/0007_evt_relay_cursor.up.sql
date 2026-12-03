CREATE TABLE jammy.evt_relay_cursor (
    relay text NOT NULL,
    source_table text NOT NULL CHECK (source_table IN (
        'instructions', 'commands', 'compliance',
        'leader_generation', 'site_lease_state',
        'summary_1m', 'incidents'
    )),
    last_xid xid8 NOT NULL,
    last_key text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (relay, source_table)
);

-- 32-bit row xmin -> 64-bit xid8, relative to the current snapshot epoch.
CREATE FUNCTION jammy.evt_xid8(x xid) RETURNS xid8
LANGUAGE sql STABLE PARALLEL SAFE
RETURN (
    (((pg_snapshot_xmax(pg_current_snapshot())::text::bigint >> 32)
      - (x::text::bigint > (pg_snapshot_xmax(pg_current_snapshot())::text::bigint & 4294967295))::int
     ) << 32) | x::text::bigint
)::text::xid8;

CREATE FUNCTION jammy.evt_ts(ts timestamptz) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"');
