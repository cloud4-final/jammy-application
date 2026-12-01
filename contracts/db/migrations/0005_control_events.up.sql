CREATE TABLE jammy.control_events (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    event_type text NOT NULL CHECK (event_type IN (
        'instruction.received', 'instruction.allocated', 'command.result',
        'instruction.status', 'ranking.updated'
    )),
    site_id text NOT NULL,
    instruction_id text,
    generation bigint,
    epoch bigint,
    data jsonb NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz
);
CREATE INDEX control_events_unpublished ON jammy.control_events (seq)
    WHERE published_at IS NULL;
CREATE INDEX control_events_published_at ON jammy.control_events (published_at)
    WHERE published_at IS NOT NULL;

CREATE FUNCTION jammy.rfc3339_ms(ts timestamptz) RETURNS text
LANGUAGE sql IMMUTABLE STRICT
RETURN to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"');
