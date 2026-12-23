INSERT INTO jammy.commands
    (command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status)
SELECT gen_random_uuid(), $1, asset_id, reduction_kw::numeric, $4, $5, 'pending'
FROM unnest($2::text[], $3::text[]) AS share (asset_id, reduction_kw)
ON CONFLICT (instruction_id, asset_id) DO NOTHING
