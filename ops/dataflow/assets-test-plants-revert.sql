BEGIN;
DELETE FROM jammy.assets
 WHERE asset_id IN ('plant-test-01', 'plant-test-02', 'plant-test-03') AND tenant_id = 'tenant-test';
DELETE FROM jammy.curtailment_ranking
 WHERE asset_id IN ('plant-test-01', 'plant-test-02', 'plant-test-03');
DELETE FROM jammy.latest_state
 WHERE routing_key IN ('plant-test-01', 'plant-test-02', 'plant-test-03');
COMMIT;
