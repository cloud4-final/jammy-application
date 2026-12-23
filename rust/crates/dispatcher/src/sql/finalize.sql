WITH updated AS (
    UPDATE jammy.instructions AS i
    SET status = CASE WHEN targets.acked_kw = i.target_reduction_kw
                      THEN 'dispatched' ELSE 'partially_dispatched' END
    FROM (
        SELECT coalesce(sum(reduction_kw) FILTER (WHERE status = 'acked'), 0) AS acked_kw,
               count(*) FILTER (WHERE status = 'pending') AS pending
        FROM jammy.commands WHERE instruction_id = $1
    ) AS targets
    WHERE i.instruction_id = $1 AND i.status = 'dispatching' AND targets.pending = 0
    RETURNING i.instruction_id, i.status
), event AS (
    INSERT INTO jammy.control_events
        (event_type, site_id, instruction_id, generation, epoch, data)
    SELECT 'instruction.status', $2, instruction_id, $3, $4,
        jsonb_build_object('status', status, 'previous_status', 'dispatching')
    FROM updated WHERE $5
)
SELECT status FROM updated
