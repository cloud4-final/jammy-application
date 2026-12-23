INSERT INTO jammy.site_lease_state (site_id, holder, epoch, fenced, renewed_at)
VALUES ($1, $2, $3, $4, clock_timestamp() - ($5 * interval '1 second'))
ON CONFLICT (site_id) DO UPDATE SET
    holder = EXCLUDED.holder, epoch = EXCLUDED.epoch,
    fenced = EXCLUDED.fenced,
    renewed_at = CASE WHEN EXCLUDED.fenced
                      AND jammy.site_lease_state.epoch = EXCLUDED.epoch
                      THEN jammy.site_lease_state.renewed_at
                      ELSE EXCLUDED.renewed_at END
WHERE jammy.site_lease_state.epoch <= EXCLUDED.epoch
