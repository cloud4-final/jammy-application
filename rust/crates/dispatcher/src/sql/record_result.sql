WITH updated AS (
    UPDATE jammy.commands SET status = $1,
        acked_at = CASE WHEN $1 = 'acked' THEN now() END
    WHERE command_id = $2::text::uuid AND status = 'pending' AND generation = $3 AND epoch = $4
    RETURNING *
)
INSERT INTO jammy.control_events
    (event_type, site_id, instruction_id, generation, epoch, data)
SELECT 'command.result', $5, instruction_id, generation, epoch,
    jsonb_build_object(
        'command_id', command_id, 'asset_id', asset_id,
        'reduction_kw', reduction_kw::text, 'status', status,
        'sent_at', jammy.rfc3339_ms(sent_at),
        'acked_at', jammy.rfc3339_ms(acked_at)
    )
FROM updated WHERE $6
