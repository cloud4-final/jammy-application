SELECT DISTINCT c.asset_id
FROM jammy.commands AS c
JOIN jammy.instructions AS i USING (instruction_id)
WHERE c.instruction_id <> $1
  AND c.status IN ('pending', 'acked')
  AND i.status IN ('dispatching', 'dispatched', 'partially_dispatched')
  AND i.valid_until > now()
