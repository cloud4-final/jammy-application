INSERT INTO jammy.allocation_exclusions (instruction_id, asset_id, reasons)
SELECT $1, asset_id, reasons
FROM jsonb_to_recordset($2::jsonb) AS excluded (asset_id text, reasons text[])
