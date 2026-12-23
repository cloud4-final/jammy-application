SELECT count(*), greatest(0, extract(epoch FROM (now() - min(received_at))))::float8
FROM jammy.instructions
WHERE status IN ('accepted','dispatching') AND valid_from <= now() AND now() < valid_until
