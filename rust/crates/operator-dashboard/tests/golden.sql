INSERT INTO jammy.assets VALUES
		    ('plant-a', 'tenant-1', 'solar', 50),
		    ('plant-b', 'tenant-1', 'solar', 12.5),
		    ('plant-zero', 'tenant-2', 'solar', 0),
		    ('plant-idle', 'tenant-2', 'solar', 1234.567),
		    ('wind-x', 'tenant-2', 'synth-small', 5);
		INSERT INTO jammy.latest_state (routing_key, profile, primary_value, event_time) VALUES
		    ('plant-a', 'solar', 12.3456, now() - interval '10 seconds'),
		    ('plant-b', 'solar', 3, now() - interval '10 seconds'),
		    ('plant-zero', 'solar', -5, now() - interval '10 seconds'),
		    ('plant-idle', 'solar', 7, now() - interval '3 hours');
		INSERT INTO jammy.curtailment_ranking
		    (asset_id, rank_order, cumulative_reduction_kw, last_curtailed_round_at, last_acked_at, abnormal, updated_at)
		VALUES
		    ('plant-a', 1, 5.5, '2026-12-01T09:00:00.123456Z', '2026-12-01T09:00:05Z', '{}', '2026-12-01T09:10:00Z'),
		    ('plant-b', NULL, 0, NULL, NULL, ARRAY['no_telemetry','drop'], '2026-12-01T09:10:00.5Z'),
		    ('plant-idle', 2, 1234.5678, NULL, NULL, '{}', '2026-12-01T09:10:00Z');
INSERT INTO jammy.instructions
		    (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source, allocation_mode, received_at)
		VALUES
		    ('round/one', '{}', 'hash', 20, '2026-12-01T09:00:00.123456Z', '2026-12-01T09:30:00Z', 'dispatched', 'https', 'ranking', '2026-12-01T08:59:00Z'),
		    ('{long}', '{}', 'hash', 0.0005, '2026-11-01T00:00:00Z', '2026-11-01T00:30:00.5Z', 'expired', 'https', 'proportional', '2026-10-31T23:59:59.999999Z'),
		    ('targeted', '{"routing_keys":["plant-a"]}', 'hash', 1, '2026-12-01T09:00:00Z', '2026-12-01T09:30:00Z', 'accepted', 'https', NULL, '2026-12-01T08:00:00Z');
INSERT INTO jammy.allocation_exclusions VALUES ('round/one', 'plant-b', ARRAY['drop','no_telemetry']);
INSERT INTO jammy.compliance (instruction_id, asset_id, expected_kw, observed_reduction_kw, verdict) VALUES
		    ('round/one', 'plant-a', 5, 2.5, 'not_met'),
		    ('round/one', 'plant-idle', 1.2345, 0, 'no_data');
INSERT INTO jammy.commands
		    (command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status, sent_at, acked_at)
		VALUES
		    ('00000000-0000-4000-8000-000000000001', 'round/one', 'plant-a', 5, 1, 1, 'acked', '2026-12-01T09:00:01.5Z', '2026-12-01T09:00:02Z'),
		    ('00000000-0000-4000-8000-000000000002', 'round/one', 'plant-zero', 0, 1, 1, 'pending', NULL, NULL),
		    ('00000000-0000-4000-8000-000000000003', 'round/one', 'plant-idle', 1.2345, 1, 1, 'acked', '2026-12-01T09:00:01Z', '2026-12-01T09:00:03.000001Z'),
		    ('00000000-0000-4000-8000-000000000004', '{long}', 'plant-a', 1000000, 1, 1, 'timeout', '2026-11-01T00:00:01Z', NULL);
INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details) VALUES
		    ('plant-a', 'solar', 'drop', date_trunc('second', now()) - interval '3 minutes',
		     date_trunc('second', now()) - interval '2 minutes',
		     '{"kw":10.50,"big":12345678901234567890,"nested":{"none":null,"list":[]}}'),
		    ('plant-b', 'solar', 'over_capacity', now() - interval '2 minutes 0.25 seconds',
		     now() - interval '1 minute', '{}'),
		    ('wind-x', 'synth-small', 'drop', now() - interval '2 minutes', now() - interval '1 minute', '{}');
CREATE TABLE jammy.summary_1m_20261201 PARTITION OF jammy.summary_1m
		    FOR VALUES FROM ('2026-12-01T00:00:00Z') TO ('2026-12-02T00:00:00Z');
INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max) VALUES
		    ('solar', 'plant-a', '2026-12-01T08:59:00Z', 2, 21, 10, 11),
		    ('solar', 'plant-a', '2026-12-01T09:03:00Z', 3, 10, 3, 4),
		    ('solar', 'plant-a', '2026-12-01T09:10:00Z', 0, 0, 0, 0),
		    ('solar', 'plant-a', '2026-12-01T09:11:00Z', 7, 0, 0, 0);
