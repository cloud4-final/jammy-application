WITH inserted AS (
    INSERT INTO jammy.instructions
        (instruction_id,body,body_sha256,target_reduction_kw,valid_from,valid_until,status,source)
    VALUES (
        $1, $2, $3, $4::text::numeric, $5, $6::timestamptz,
        CASE WHEN $6::timestamptz <= clock_timestamp() THEN 'expired' ELSE 'accepted' END,
        'sqs'
    )
    ON CONFLICT (instruction_id) DO NOTHING RETURNING *
), event AS (
    INSERT INTO jammy.control_events (event_type, site_id, instruction_id, data)
    SELECT 'instruction.received', $7, instruction_id,
        jsonb_build_object(
            'status', status, 'source', source,
            'target_reduction_kw', target_reduction_kw::text,
            'valid_from', jammy.rfc3339_ms(valid_from),
            'valid_until', jammy.rfc3339_ms(valid_until),
            'routing_keys', $8::text[], 'body_sha256', body_sha256
        )
    FROM inserted WHERE $9
)
SELECT instruction_id FROM inserted
