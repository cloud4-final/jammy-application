INSERT INTO jammy.assets
		SELECT asset, 'tenant', 'solar', 50 FROM unnest(ARRAY[
		    'excluded','pending','stale_epoch','timeout','error','not_met','no_data','awaiting_compliance','met','no_command'
		]) AS asset;
		INSERT INTO jammy.latest_state (routing_key, profile, primary_value, event_time) VALUES
		    ('met', 'solar', 12.25, now() - interval '10 seconds'),
		    ('no_data', 'solar', 4.25, now() - interval '10 seconds'),
		    ('excluded', 'solar', 30, now() - interval '100 seconds'),
		    ('noise', 'synth-small', 99, now() - interval '10 seconds'),
		    ('pending', 'solar', 2, now() + interval '60 seconds'),
		    ('timeout', 'solar', 100, now() + interval '600 seconds'),
		    ('unregistered', 'solar', 77, now() - interval '10 seconds');
		INSERT INTO jammy.curtailment_ranking
		    (asset_id, rank_order, cumulative_reduction_kw, abnormal)
		VALUES ('excluded', NULL, 0, ARRAY['no_telemetry','drop']), ('met', 1, 5, '{}');
INSERT INTO jammy.instructions
		    (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until, status, source, allocation_mode, received_at)
		VALUES ('round/one', '{}', 'hash', 20, '{start}', '{end}', 'dispatched', 'https', 'ranking', '{now}'),
		       ('old', '{}', 'hash', 20, '{start}', '{end}', 'expired', 'https', NULL, '{old}');
INSERT INTO jammy.allocation_exclusions VALUES ('round/one', 'excluded', ARRAY['drop']);
		INSERT INTO jammy.compliance (instruction_id, asset_id, expected_kw, observed_reduction_kw, verdict)
		VALUES ('round/one', 'met', 5, 5, 'met'),
		       ('round/one', 'not_met', 5, 2.5, 'not_met'),
		       ('round/one', 'no_data', 5, 0, 'no_data');
		INSERT INTO jammy.incidents (routing_key, profile, kind, window_start, window_end, details)
		VALUES ('excluded', 'solar', 'drop', now() - interval '2 minutes', now() - interval '1 minute', '{"kw":10}');
INSERT INTO jammy.commands
		   (command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status, sent_at, acked_at)
		SELECT gen_random_uuid(), 'round/one', asset, 5, 1, 1, status, '{start}'::timestamptz,
		       CASE WHEN status = 'acked' THEN '{start}'::timestamptz END
		FROM (VALUES ('pending','pending'), ('stale_epoch','stale_epoch'), ('timeout','timeout'), ('error','error'),
		             ('not_met','acked'), ('no_data','acked'), ('awaiting_compliance','acked'), ('met','acked')) c(asset,status);
INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max)
		SELECT 'solar', 'met', '{now}'::timestamptz - make_interval(mins => minutes), 2, 21, 10, 11
		FROM unnest(ARRAY[57,46,42,10]) AS minutes;
