macro_rules! fresh {
    () => {
        "s.event_time BETWEEN now() - make_interval(secs => $1) AND now() + interval '300 seconds'"
    };
}

macro_rules! instructions {
    ($rest:literal) => {
        concat!(
            "
    SELECT i.instruction_id, i.status, i.allocation_mode, i.target_reduction_kw,
           i.valid_from, i.valid_until, i.received_at,
           coalesce((SELECT sum(c.reduction_kw) FROM jammy.commands c
                     WHERE c.instruction_id = i.instruction_id AND c.status = 'acked'), 0)
               AS dispatched_kw,
           (SELECT sum(m.observed_reduction_kw) FROM jammy.compliance m
            WHERE m.instruction_id = i.instruction_id) AS observed_reduction_kw
    FROM jammy.instructions i ",
            $rest
        )
    };
}

macro_rules! ranking {
    ($rest:literal) => {
        concat!(
            "
    SELECT r.rank_order, r.asset_id, a.tenant_id, a.capacity_kw,
           coalesce(greatest(s.primary_value, 0)::numeric, 0) AS current_power_kw,
           r.cumulative_reduction_kw, r.last_curtailed_round_at, r.last_acked_at,
           r.abnormal, r.updated_at
    FROM jammy.curtailment_ranking r
    JOIN jammy.assets a USING (asset_id)
    LEFT JOIN jammy.latest_state s ON s.routing_key = r.asset_id AND s.profile = 'solar'
        AND ",
            fresh!(),
            " ",
            $rest
        )
    };
}

macro_rules! command_columns {
    () => {
        "c.command_id::text AS command_id, c.asset_id, c.reduction_kw, c.status, c.sent_at,
           c.acked_at, m.expected_kw, m.observed_reduction_kw, m.verdict"
    };
}

macro_rules! series {
    ($rest:literal) => {
        concat!(
            "
    SELECT minute, sum::numeric / nullif(count, 0) AS power_kw
    FROM jammy.summary_1m
    WHERE routing_key = $1 AND profile = 'solar' AND count > 0 ",
            $rest
        )
    };
}

pub const OVERVIEW: &str = concat!(
    "
    SELECT coalesce(sum(greatest(s.primary_value, 0)::numeric), 0) AS total_power_kw,
           (SELECT count(*) FROM jammy.assets WHERE profile = 'solar') AS plant_count,
           max(s.event_time) AS basis_as_of
    FROM jammy.latest_state s
    JOIN jammy.assets a ON a.asset_id = s.routing_key AND a.profile = 'solar'
    WHERE s.profile = 'solar' AND ",
    fresh!()
);

pub const SUBMIT_BASIS: &str = concat!(
    "
    SELECT CASE
        WHEN cardinality($2::text[]) > 0
         AND count(DISTINCT s.routing_key) FILTER (WHERE s.routing_key = ANY($2))
             <> (SELECT count(DISTINCT key) FROM unnest($2::text[]) keys(key))
        THEN NULL
        ELSE max(s.event_time)
    END
    FROM jammy.latest_state s
    JOIN jammy.assets a ON a.asset_id = s.routing_key AND a.profile = 'solar'
    WHERE s.profile = 'solar' AND ",
    fresh!()
);

pub const RANKING_COUNTS: &str = "
    SELECT count(*) FILTER (WHERE rank_order IS NOT NULL) AS normal_count,
           count(*) FILTER (WHERE rank_order IS NULL) AS abnormal_count
    FROM jammy.curtailment_ranking";

pub const ABNORMAL_COUNTS: &str = "
    SELECT reason, count(*) AS count FROM jammy.curtailment_ranking
    CROSS JOIN LATERAL unnest(abnormal) AS reason GROUP BY reason";

pub const INSTRUCTION_COUNTS: &str = "
    SELECT status, count(*) AS count FROM jammy.instructions
    WHERE received_at >= now() - interval '24 hours' GROUP BY status";

pub const TREND: &str = "
    SELECT minute, count(*) AS plant_count, sum(greatest(sum / count, 0))::numeric AS power_kw
    FROM jammy.summary_1m
    WHERE profile = 'solar' AND count > 0
      AND minute >= date_trunc('minute', now()) - interval '61 minutes'
      AND minute < date_trunc('minute', now()) - interval '1 minute'
    GROUP BY minute ORDER BY minute";

pub const INSTRUCTIONS: &str =
    instructions!(r#"ORDER BY i.received_at DESC, i.instruction_id COLLATE "C" LIMIT $1"#);

pub const INSTRUCTION: &str = instructions!("WHERE i.instruction_id = $1");

pub const INSTRUCTION_COMMANDS: &str = concat!(
    "SELECT ",
    command_columns!(),
    r#" FROM jammy.commands c
    LEFT JOIN jammy.compliance m USING (instruction_id, asset_id)
    WHERE c.instruction_id = $1 ORDER BY c.asset_id COLLATE "C""#
);

pub const EXCLUSIONS: &str = r#"
    SELECT asset_id, reasons FROM jammy.allocation_exclusions
    WHERE instruction_id = $1 ORDER BY asset_id COLLATE "C""#;

pub const RANKING: &str = ranking!(r#"ORDER BY r.rank_order NULLS LAST, r.asset_id COLLATE "C""#);

pub const PLANT_RANKING: &str = ranking!("WHERE r.asset_id = $2");

pub const MAP_RESOURCES: &str = concat!(
    "SELECT a.asset_id, a.tenant_id, a.profile, a.capacity_kw,
            s.primary_value::numeric AS current_power_kw
     FROM jammy.assets a
     LEFT JOIN jammy.latest_state s ON s.routing_key = a.asset_id AND s.profile = a.profile AND ",
    fresh!(),
    " WHERE a.asset_id = ANY($2::text[]) AND a.profile IN ('ess', 'datacenter')
      ORDER BY a.asset_id"
);

pub const ANOMALIES: &str = "
    SELECT kind, routing_key, window_start, window_end, details
    FROM jammy.incidents WHERE profile = 'solar'
      AND window_end >= now() - make_interval(mins => $1)
    ORDER BY window_end DESC, id DESC";

pub const PLANT: &str = concat!(
    "
    SELECT a.asset_id, a.tenant_id, a.profile, a.capacity_kw,
           coalesce(greatest(s.primary_value, 0)::numeric, 0) AS current_power_kw
    FROM jammy.assets a LEFT JOIN jammy.latest_state s
        ON s.routing_key = a.asset_id AND s.profile = 'solar' AND ",
    fresh!(),
    " WHERE a.asset_id = $2 AND a.profile = 'solar'"
);

pub const PLANT_COMMANDS: &str = concat!(
    "SELECT ",
    command_columns!(),
    r#", i.instruction_id, i.status AS instruction_status,
           i.allocation_mode, i.target_reduction_kw, i.valid_from, i.valid_until, i.received_at
    FROM jammy.commands c
    JOIN jammy.instructions i USING (instruction_id)
    LEFT JOIN jammy.compliance m USING (instruction_id, asset_id)
    WHERE c.asset_id = $1
    ORDER BY i.received_at DESC, i.instruction_id COLLATE "C" LIMIT 50"#
);

pub const RECENT_SERIES: &str =
    series!("AND minute BETWEEN now() - interval '60 minutes' AND now() ORDER BY minute");

pub const SELECTED_SERIES: &str = series!(
    "AND minute BETWEEN $2::timestamptz - interval '10 minutes'
                   AND least($3::timestamptz + interval '10 minutes', now()) ORDER BY minute"
);

pub const SELECTED_INSTRUCTION: &str = "
    SELECT i.instruction_id, i.status, i.allocation_mode, i.valid_until, i.body,
           c.status AS command_status, m.verdict, e.reasons,
           date_trunc('minute', i.valid_from, 'UTC') AS start_minute,
           date_trunc('minute', grace_end, 'UTC')
               + CASE WHEN grace_end = date_trunc('minute', grace_end, 'UTC')
                      THEN interval '0' ELSE interval '1 minute' END AS observed_at
    FROM jammy.instructions i
    CROSS JOIN LATERAL (
        SELECT i.valid_from + make_interval(secs => $1) AS grace_end
    ) grace
    LEFT JOIN jammy.commands c ON c.instruction_id = i.instruction_id AND c.asset_id = $2
    LEFT JOIN jammy.compliance m ON m.instruction_id = i.instruction_id AND m.asset_id = $2
    LEFT JOIN jammy.allocation_exclusions e
        ON e.instruction_id = i.instruction_id AND e.asset_id = $2
    WHERE i.instruction_id = $3";

pub const MEASUREMENT: &str = "
    WITH bounds AS (
        SELECT $1::timestamptz - interval '1 minute' AS baseline_at,
               $2::timestamptz AS observed_at
    )
    SELECT $3::text AS instruction_id, baseline_at, observed_at,
           a.sum::numeric / nullif(a.count, 0) AS baseline_power_kw,
           b.sum::numeric / nullif(b.count, 0) AS observed_power_kw
    FROM bounds
    LEFT JOIN jammy.summary_1m a
        ON a.profile = 'solar' AND a.routing_key = $4 AND a.minute = baseline_at
        AND baseline_at + interval '1 minute' <= now()
    LEFT JOIN jammy.summary_1m b
        ON b.profile = 'solar' AND b.routing_key = $4 AND b.minute = observed_at
        AND observed_at + interval '1 minute' <= least($5::timestamptz, now())";

pub const SYSTEM: [(&str, &str); 6] = [
    (
        "metering",
        "
    SELECT json_build_object(
        'last_event_at', max(s.event_time) FILTER (WHERE s.event_time <= now() + interval '300 seconds'),
        'last_updated_at', max(s.updated_at),
        'plant_count', count(*),
        'silent_count', count(*) FILTER (WHERE s.event_time IS NULL
            OR s.event_time NOT BETWEEN now() - make_interval(secs => $1) AND now() + interval '300 seconds'))
    FROM jammy.assets a
    LEFT JOIN jammy.latest_state s ON s.routing_key = a.asset_id AND s.profile = 'solar'
    WHERE a.profile = 'solar'",
    ),
    (
        "summary",
        "
    SELECT json_build_object('last_minute', max(m.minute))
    FROM jammy.assets a
    CROSS JOIN LATERAL (
        SELECT s.minute FROM jammy.summary_1m s
        WHERE s.profile = 'solar' AND s.routing_key = a.asset_id
          AND s.minute >= now() - interval '2 hours' AND s.minute <= now()
        ORDER BY s.minute DESC LIMIT 1
    ) m
    WHERE a.profile = 'solar'",
    ),
    (
        "dispatch",
        "
    SELECT json_build_object(
        'leaders', (
            SELECT coalesce(json_agg(json_build_object('name', l.name, 'holder', l.holder,
                'generation', l.generation, 'acquired_at', l.acquired_at) ORDER BY l.name), '[]')
            FROM (SELECT * FROM jammy.leader_generation ORDER BY name LIMIT 20) l),
        'pending_commands', (
            SELECT count(*) FROM (
                SELECT instruction_id FROM jammy.instructions WHERE valid_until >= now() LIMIT 200
            ) i JOIN jammy.commands c USING (instruction_id) WHERE c.status = 'pending'))",
    ),
    (
        "leases",
        "
    SELECT coalesce(json_agg(json_build_object('site_id', l.site_id, 'holder', l.holder,
        'epoch', l.epoch, 'fenced', l.fenced, 'renewed_at', l.renewed_at) ORDER BY l.site_id), '[]')
    FROM (SELECT * FROM jammy.site_lease_state ORDER BY site_id LIMIT 20) l",
    ),
    (
        "archive",
        "
    SELECT json_build_object('partition_name', e.partition_name, 'rows', e.rows,
        'exported_at', e.exported_at, 'dropped_at', e.dropped_at)
    FROM jammy.archive_exports e ORDER BY e.exported_at DESC LIMIT 1",
    ),
    (
        "quarantine",
        "
    SELECT json_build_object(
        'day_count', count(*) FILTER (WHERE q.received_at >= now() - interval '24 hours'),
        'last_received_at', max(q.received_at),
        'capped', count(*) FILTER (WHERE q.received_at >= now() - interval '24 hours') = 1000)
    FROM (SELECT received_at FROM jammy.quarantine ORDER BY id DESC LIMIT 1000) q",
    ),
];

pub const AUDIT: &str = r#"
    WITH chosen AS MATERIALIZED (
        SELECT instruction_id, source, status, target_reduction_kw, received_at
        FROM jammy.instructions
        WHERE received_at >= now() - make_interval(mins => $1) AND ($2 = '' OR instruction_id = $2)
        ORDER BY received_at DESC LIMIT 200
    ), counted AS (
        SELECT 'command' AS kind, c.instruction_id, i.source, date_trunc('second', c.sent_at) AS second,
               min(c.sent_at) AS occurred_at, c.status AS result, count(*) AS plants,
               sum(c.reduction_kw) AS reduction_kw
        FROM chosen i JOIN jammy.commands c USING (instruction_id)
        WHERE c.sent_at IS NOT NULL AND $3 IN ('', 'command')
        GROUP BY c.instruction_id, i.source, second, c.status
        UNION ALL
        SELECT 'compliance', m.instruction_id, i.source, date_trunc('second', m.checked_at) AS second,
               min(m.checked_at), m.verdict, count(*), sum(m.observed_reduction_kw)
        FROM chosen i JOIN jammy.compliance m USING (instruction_id)
        WHERE $3 IN ('', 'compliance')
        GROUP BY m.instruction_id, i.source, second, m.verdict
    )
    SELECT e.*, (SELECT count(*) FROM chosen) AS instruction_count FROM (
        SELECT received_at AS occurred_at, 'instruction' AS kind, instruction_id, source,
               json_build_object(status, 1) AS results, target_reduction_kw AS reduction_kw,
               0::bigint AS plant_count
        FROM chosen WHERE $3 IN ('', 'instruction')
        UNION ALL
        SELECT min(occurred_at), kind, instruction_id, source,
               json_object_agg(result, plants ORDER BY result), sum(reduction_kw), sum(plants)::bigint
        FROM counted GROUP BY kind, instruction_id, source, second
    ) e
    ORDER BY e.occurred_at DESC, e.kind, e.instruction_id COLLATE "C"
    LIMIT $4"#;

pub const AUDIT_PLANTS: &str = r#"
    SELECT g.place, p.asset_id, p.result, p.reduction_kw
    FROM unnest($1::text[], $2::text[], $3::timestamptz[]) WITH ORDINALITY
        AS g(kind, instruction_id, occurred_at, place)
    CROSS JOIN LATERAL (
        SELECT * FROM (
            SELECT asset_id, status AS result, reduction_kw FROM jammy.commands c
            WHERE g.kind = 'command' AND c.instruction_id = g.instruction_id
              AND date_trunc('second', c.sent_at) = date_trunc('second', g.occurred_at)
            UNION ALL
            SELECT asset_id, verdict, observed_reduction_kw FROM jammy.compliance m
            WHERE g.kind = 'compliance' AND m.instruction_id = g.instruction_id
              AND date_trunc('second', m.checked_at) = date_trunc('second', g.occurred_at)
        ) every ORDER BY asset_id COLLATE "C" LIMIT 50
    ) p
    ORDER BY g.place, p.asset_id COLLATE "C""#;

pub const AUDIT_CONTROL: &str = "
    SELECT occurred_at, event_type AS kind, instruction_id, NULL AS source,
           CASE WHEN data ? 'status' THEN json_build_object(data->>'status', 1) END AS results,
           NULL::numeric AS reduction_kw, 0::bigint AS plant_count, 0::bigint AS instruction_count
    FROM (SELECT * FROM jammy.control_events ORDER BY seq DESC LIMIT 20000) e
    WHERE occurred_at >= now() - make_interval(mins => $1) AND ($2 = '' OR instruction_id = $2)
      AND event_type IN ('instruction.allocated', 'instruction.status')
    ORDER BY occurred_at DESC, seq DESC LIMIT $3";
