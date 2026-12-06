BEGIN;
INSERT INTO jammy.assets (asset_id, tenant_id, profile, capacity_kw) VALUES
  ('plant-test-01', 'tenant-test', 'solar', 20.000),
  ('plant-test-02', 'tenant-test', 'solar', 20.000),
  ('plant-test-03', 'tenant-test', 'solar', 20.000)
ON CONFLICT (asset_id) DO NOTHING;
COMMIT;
