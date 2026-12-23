WITH target AS (
    SELECT instruction_id, status FROM jammy.instructions
    WHERE status IN ('accepted', 'dispatching') AND valid_until <= now()
    FOR UPDATE
), updated AS (
    UPDATE jammy.instructions AS i SET status = 'expired'
    FROM target WHERE i.instruction_id = target.instruction_id
    RETURNING i.instruction_id, target.status AS previous_status
), event AS (
    INSERT INTO jammy.control_events
        (event_type, site_id, instruction_id, generation, epoch, data)
    SELECT 'instruction.status', $1, instruction_id, $2, $3,
        jsonb_build_object('status', 'expired', 'previous_status', previous_status)
    FROM updated WHERE $4
)
SELECT instruction_id, previous_status FROM updated
