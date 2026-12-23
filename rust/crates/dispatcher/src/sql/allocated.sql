WITH updated AS (
    UPDATE jammy.instructions SET status = 'dispatching', allocation_mode = $1
    WHERE instruction_id = $2
    RETURNING instruction_id, allocation_mode
)
INSERT INTO jammy.control_events
    (event_type, site_id, instruction_id, generation, epoch, data)
SELECT 'instruction.allocated', $3, u.instruction_id, $4, $5,
    jsonb_build_object(
        'allocation_mode', u.allocation_mode,
        'commands', coalesce((
            SELECT jsonb_agg(jsonb_build_object(
                'command_id', command_id, 'asset_id', asset_id,
                'reduction_kw', reduction_kw::text
            ) ORDER BY asset_id)
            FROM jammy.commands WHERE instruction_id = u.instruction_id
        ), '[]'),
        'exclusions', coalesce((
            SELECT jsonb_agg(jsonb_build_object(
                'asset_id', asset_id, 'reasons', reasons
            ) ORDER BY asset_id)
            FROM jammy.allocation_exclusions
            WHERE instruction_id = u.instruction_id
        ), '[]')
    )
FROM updated AS u WHERE $6
