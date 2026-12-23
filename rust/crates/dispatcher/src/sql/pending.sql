SELECT command_id::text, asset_id, reduction_kw::text FROM jammy.commands
WHERE instruction_id = $1 AND status = 'pending' ORDER BY asset_id
