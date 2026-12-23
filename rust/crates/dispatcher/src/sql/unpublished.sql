SELECT event_id::text, seq, event_type, site_id,
       jammy.rfc3339_ms(occurred_at) AS occurred_at,
       instruction_id, generation, epoch, data::text
FROM jammy.control_events
WHERE published_at IS NULL ORDER BY seq LIMIT $1
