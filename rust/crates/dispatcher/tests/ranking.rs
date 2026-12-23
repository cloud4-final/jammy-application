mod support;

use dispatcher::dispatch::Options;
use serde_json::{Value, json};
use support::*;
use testkit::Database;

async fn add(database: &Database, assets: &str) {
    database
        .execute(&format!(
            "INSERT INTO jammy.assets SELECT asset, 'tenant-a', 'solar', 100
                FROM unnest('{{{assets}}}'::text[]) AS asset;
             INSERT INTO jammy.latest_state SELECT asset, 'solar', 40, now(), now()
                FROM unnest('{{{assets}}}'::text[]) AS asset"
        ))
        .await;
}

#[tokio::test]
async fn ranks_by_first_ack_then_total_then_asset() {
    let database = Database::migrated().await;
    reset(&database).await;
    add(&database, "A,a,b,c,d,e,f,g").await;
    database
        .execute(
            "INSERT INTO jammy.instructions
                (instruction_id, body, body_sha256, target_reduction_kw,
                 valid_from, valid_until, status, source, received_at)
             SELECT round, '', '', 50, now() - interval '1 hour', now(), 'dispatched',
                'https', now() - received * interval '1 minute'
             FROM (VALUES ('round-a', 20), ('round-b', 30), ('round-z', 40))
                AS rounds (round, received);
             INSERT INTO jammy.commands
                (command_id, instruction_id, asset_id, reduction_kw, generation, epoch,
                 status, sent_at, acked_at)
             SELECT gen_random_uuid(), round, asset, kw, 1, 0, status,
                now() - interval '1 hour', now() - ack * interval '1 minute'
             FROM (VALUES ('round-a', 'a', 20, 'acked', 10),
                ('round-a', 'b', 10, 'acked', 8),
                ('round-a', 'c', 10, 'acked', 9),
                ('round-a', 'e', 60000000000, 'acked', 9),
                ('round-b', 'd', 1, 'acked', 10),
                ('round-z', 'e', 60000000000, 'acked', 5),
                ('round-a', 'f', 50, 'timeout', NULL),
                ('round-b', 'f', 50, 'error', NULL),
                ('round-z', 'g', 50, 'stale_epoch', NULL))
                AS commands (round, asset, kw, status, ack)",
        )
        .await;
    let leader = leading(&database).await;
    let rig = rig(&leader, None, ranked("http://127.0.0.1:1"));
    rig.dispatcher.refresh_ranking().await.unwrap();
    let sql = "SELECT json_agg(json_build_array(asset_id, rank_order,
            trim_scale(cumulative_reduction_kw)::text) ORDER BY rank_order)
        FROM jammy.curtailment_ranking";
    assert_eq!(
        one::<Value>(&database, sql, &[]).await,
        json!([
            ["A", 1, "0"],
            ["f", 2, "0"],
            ["g", 3, "0"],
            ["solar-1", 4, "0"],
            ["b", 5, "10"],
            ["c", 6, "10"],
            ["a", 7, "20"],
            ["d", 8, "1"],
            ["e", 9, "120000000000"]
        ])
    );
    let sql = "SELECT count(DISTINCT last_curtailed_round_at)
            FILTER (WHERE asset_id = ANY('{a,b,c,d}')) = 1
        AND max(last_curtailed_round_at) FILTER (WHERE asset_id = 'e')
            > max(last_curtailed_round_at) FILTER (WHERE asset_id = 'd')
        AND count(last_acked_at) FILTER (WHERE rank_order <= 4) = 0
        FROM jammy.curtailment_ranking";
    assert!(one::<bool>(&database, sql, &[]).await);
}

#[tokio::test]
async fn excludes_abnormal_assets() {
    let database = Database::migrated().await;
    reset(&database).await;
    let assets = "missing,stale,future,drop,covered,failed,recovered";
    add(&database, assets).await;
    database
        .execute(
            "DELETE FROM jammy.latest_state WHERE routing_key = 'missing';
             UPDATE jammy.latest_state SET event_time = now() - interval '121 seconds'
                WHERE routing_key = 'stale';
             UPDATE jammy.latest_state SET event_time = now() + interval '10 minutes'
                WHERE routing_key = 'future';
             UPDATE jammy.latest_state SET event_time = now() + interval '1 second'
                WHERE routing_key = 'solar-1';
             INSERT INTO jammy.assets VALUES ('synth', 'tenant-a', 'synth-small', 10);
             INSERT INTO jammy.incidents
                (routing_key, profile, kind, window_start, window_end, details)
             SELECT asset, profile, kind, now() - starts * interval '1 minute',
                now() - ends * interval '1 minute', '{}'
             FROM (VALUES ('missing', 'solar', 'over_capacity', 4, 3),
                ('drop', 'solar', 'drop', 4, 3),
                ('covered', 'solar', 'drop', 2, 1),
                ('recovered', 'solar', 'over_capacity', 17, 16),
                ('solar-1', 'synth-small', 'drop', 3, 2))
                AS incidents (asset, profile, kind, starts, ends);
             INSERT INTO jammy.instructions
                (instruction_id, body, body_sha256, target_reduction_kw,
                 valid_from, valid_until, status, source)
             SELECT round, '', '', 25, now() - interval '20 minutes',
                now() + interval '1 minute', 'dispatched', 'https'
             FROM (VALUES ('earlier'), ('latest'), ('unsent')) AS rounds (round);
             INSERT INTO jammy.commands
                (command_id, instruction_id, asset_id, reduction_kw, generation, epoch,
                 status, sent_at, acked_at)
             SELECT gen_random_uuid(), round, asset, 5, 1, 0, status,
                now() - sent * interval '1 minute',
                CASE WHEN status = 'acked' THEN now() - interval '2 minutes' END
             FROM (VALUES ('latest', 'drop', 'acked', 2),
                ('latest', 'covered', 'acked', 3),
                ('latest', 'failed', 'timeout', 3),
                ('unsent', 'failed', 'pending', NULL),
                ('latest', 'recovered', 'stale_epoch', 3),
                ('earlier', 'recovered', 'error', 3),
                ('latest', 'solar-1', 'error', 16))
                AS commands (round, asset, status, sent)",
        )
        .await;
    let leader = leading(&database).await;
    let rig = rig(&leader, None, ranked("http://127.0.0.1:1"));
    rig.dispatcher.refresh_ranking().await.unwrap();
    let sql = "SELECT json_object_agg(asset_id, json_build_array(rank_order, abnormal))
        FROM jammy.curtailment_ranking";
    assert_eq!(
        one::<Value>(&database, sql, &[]).await,
        json!({
            "missing": [null, ["no_telemetry", "over_capacity"]],
            "stale": [null, ["no_telemetry"]],
            "future": [null, ["no_telemetry"]],
            "drop": [null, ["drop"]],
            "covered": [3, []],
            "failed": [null, ["command_failed"]],
            "recovered": [1, []],
            "solar-1": [2, []],
        })
    );
}

#[tokio::test]
async fn refreshes_only_as_an_active_ranking_leader() {
    let database = Database::migrated().await;
    reset(&database).await;
    let count = "SELECT count(*) FROM jammy.curtailment_ranking";
    let leader = candidate(&database.pool, "a");
    let events_on = |options| Options {
        control_events: true,
        ..options
    };
    let url = "http://127.0.0.1:1";
    let active = rig(&leader, None, events_on(ranked(url)));
    active.dispatcher.refresh_ranking().await.unwrap();
    leader.try_acquire().await.unwrap().unwrap();
    let proportional = rig(&leader, None, events_on(options(url)));
    proportional.dispatcher.refresh_ranking().await.unwrap();
    let clock = ManualClock::new();
    let lease = lease(&MemoryTable::default(), "site-a", &clock);
    let unleased = rig(&leader, Some(lease), events_on(ranked(url)));
    unleased.dispatcher.refresh_ranking().await.unwrap();
    assert_eq!(one::<i64>(&database, count, &[]).await, 0);

    active.dispatcher.refresh_ranking().await.unwrap();
    database
        .execute("UPDATE jammy.curtailment_ranking SET updated_at = '2000-01-01'")
        .await;
    active.dispatcher.refresh_ranking().await.unwrap();
    let sql = "SELECT bool_and(updated_at = '2000-01-01') FROM jammy.curtailment_ranking";
    assert!(one::<bool>(&database, sql, &[]).await);
    let row = json!({
        "asset_id": "solar-1", "rank_order": 1, "cumulative_reduction_kw": "0.000",
        "last_curtailed_round_at": null, "last_acked_at": null, "abnormal": [],
    });
    let event = |rows: Value| {
        let generation = leader.generation();
        json!(["ranking.updated", "site-a", null, generation, 0, {"rows": rows}])
    };
    assert_eq!(events(&database, "").await, [event(json!([row]))]);
    database
        .execute("DELETE FROM jammy.latest_state; DELETE FROM jammy.assets")
        .await;
    active.dispatcher.refresh_ranking().await.unwrap();
    assert_eq!(events(&database, "").await[1], event(json!([])));
    assert_eq!(one::<i64>(&database, count, &[]).await, 0);
}
