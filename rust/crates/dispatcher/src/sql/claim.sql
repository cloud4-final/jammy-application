SELECT instruction_id, body, (target_reduction_kw * 1000)::bigint, valid_until, status
FROM jammy.instructions
WHERE status IN ('accepted','dispatching') AND valid_from <= now() AND now() < valid_until
ORDER BY (status = 'dispatching') DESC, received_at, instruction_id
LIMIT 1 FOR UPDATE SKIP LOCKED
