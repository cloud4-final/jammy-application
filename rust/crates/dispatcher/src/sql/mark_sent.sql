UPDATE jammy.commands SET generation = $1, epoch = $2, sent_at = now()
WHERE command_id = $3::text::uuid AND status = 'pending'
