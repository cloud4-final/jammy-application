INSERT INTO jammy.leader_generation (name, generation, holder) VALUES ($1, 1, $2)
ON CONFLICT (name) DO UPDATE SET
    generation = jammy.leader_generation.generation + 1,
    holder = EXCLUDED.holder,
    acquired_at = now()
RETURNING generation
