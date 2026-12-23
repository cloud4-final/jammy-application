WITH updated AS (
    UPDATE jammy.instructions SET status = 'expired'
    WHERE instruction_id = $1 AND status = 'accepted'
    RETURNING instruction_id
)
INSERT INTO jammy.control_events
    (event_type, site_id, instruction_id, generation, epoch, data)
SELECT 'instruction.status', $2, instruction_id, $3, $4,
    jsonb_build_object('status', 'expired', 'previous_status', 'accepted')
FROM updated WHERE $5
