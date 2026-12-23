mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dispatcher::dispatch::{Dispatcher, Options};
use jammy_common::timefmt::isoformat;
use serde_json::{Value, json};
use support::*;
use testkit::{Database, eventually};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

async fn send(dispatcher: &Dispatcher) -> bool {
    let deadline = Instant::now() + Duration::from_secs(30);
    let stop = CancellationToken::new();
    dispatcher
        .dispatch_next(deadline, &stop, &[])
        .await
        .unwrap()
        .is_some()
}

#[tokio::test]
async fn sends_and_records_each_result() {
    let database = Database::migrated().await;
    reset(&database).await;
    instruct(&database, "i-1", "25.000", "{}").await;
    let leader = leading(&database).await;
    let gateway = Gateway::ok().await;
    let rig = rig(&leader, None, options(&format!("{}/", gateway.url)));
    assert!(send(&rig.dispatcher).await);
    let sent = gateway.all();
    let sql = "SELECT valid_until FROM jammy.instructions";
    let valid_until = one(&database, sql, &[]).await;
    assert_eq!(
        sent,
        [json!({
            "command_id": commands(&database, "i-1").await[0].0,
            "instruction_id": "i-1", "asset_id": "solar-1", "reduction_kw": "25.000",
            "generation": leader.generation(), "epoch": 0,
            "valid_until": isoformat(valid_until),
        })]
    );
    assert_eq!(commands(&database, "i-1").await[0].1, "acked");
    assert_eq!(status(&database, "i-1").await, "dispatched");
    assert!(!send(&rig.dispatcher).await);
    leader.release(None).await;

    for (code, expected, reason) in [
        (0, "timeout", "transport"),
        (409, "stale_epoch", "4xx"),
        (404, "error", "4xx"),
        (500, "error", "5xx"),
    ] {
        reset(&database).await;
        instruct(&database, "i-1", "25.000", "{}").await;
        let leader = leading(&database).await;
        let gateway = Gateway::new(move |_, _| match code {
            0 => (200, Duration::from_secs(2)),
            code => (code, Duration::ZERO),
        })
        .await;
        let rig = support::rig(
            &leader,
            None,
            Options {
                command_timeout: Duration::from_millis(300),
                ..options(&gateway.url)
            },
        );
        assert!(send(&rig.dispatcher).await);
        assert!(!send(&rig.dispatcher).await);
        assert_eq!(commands(&database, "i-1").await[0].1, expected);
        assert_eq!(status(&database, "i-1").await, "partially_dispatched");
        assert_eq!(gateway.count(), 1);
        let series =
            format!("jammy_dispatcher_commands_total{{reason=\"{reason}\",result=\"{expected}\"}}");
        assert_eq!(samples(&rig.metrics).get(&series), Some(&1.0), "{series}");
        leader.release(None).await;
    }
}

#[tokio::test]
async fn resumes_the_same_command_after_a_leader_switch() {
    let database = Database::migrated().await;
    for ranking in [false, true] {
        reset(&database).await;
        instruct(&database, "i-1", "25.000", "{}").await;
        let options = |url: &str| Options {
            control_events: true,
            ..if ranking { ranked(url) } else { options(url) }
        };
        let first = leading(&database).await;
        let second = candidate(&database.pool, "b");
        let gateway = Gateway::with(|_, _| (200, Duration::ZERO), 0).await;
        let old = rig(&first, None, options(&gateway.url));
        let task = {
            let dispatcher = old.dispatcher.clone();
            tokio::spawn(async move { send(&dispatcher).await })
        };
        eventually("first send", async || gateway.count() == 1).await;
        first.release(None).await;
        assert!(second.try_acquire().await.unwrap().is_some());
        gateway.permits.add_permits(10);
        assert!(task.await.unwrap());
        assert_eq!(commands(&database, "i-1").await[0].1, "pending");
        assert!(events(&database, "command.result").await.is_empty());

        let new = rig(&second, None, options(&gateway.url));
        assert!(send(&new.dispatcher).await);
        let sent = gateway.all();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0]["command_id"], sent[1]["command_id"]);
        assert_eq!(sent[1]["generation"], second.generation());
        assert_eq!(status(&database, "i-1").await, "dispatched");
        assert_eq!(events(&database, "instruction.allocated").await.len(), 1);
        assert_eq!(events(&database, "command.result").await.len(), 1);
        second.release(None).await;
    }
}

#[tokio::test]
async fn allocates_from_fresh_state_and_routing_keys() {
    let database = Database::migrated().await;
    reset(&database).await;
    instruct(&database, "stale", "25.000", "{}").await;
    database
        .execute("UPDATE jammy.latest_state SET event_time = now() - interval '121 seconds'")
        .await;
    let leader = leading(&database).await;
    let gateway = Gateway::ok().await;
    let rig = rig(&leader, None, options(&gateway.url));
    assert!(send(&rig.dispatcher).await);
    assert_eq!(status(&database, "stale").await, "partially_dispatched");
    assert_eq!(gateway.count(), 0);

    database
        .execute(
            "UPDATE jammy.latest_state SET event_time = now();
             INSERT INTO jammy.assets VALUES ('solar-2','tenant-a','solar',100);
             INSERT INTO jammy.latest_state VALUES ('solar-2','solar',0.29,now(),now())",
        )
        .await;
    let keys = r#"{"routing_keys":["solar-2","x\u0000"]}"#;
    instruct(&database, "routed", "0.290", keys).await;
    instruct(&database, "unreadable", "25.000", "not json").await;
    let nul = r#"{"routing_keys":["solar\u0000-1"]}"#;
    instruct(&database, "nul", "25.000", nul).await;
    instruct(&database, "normal", "25.000", "{}").await;
    for _ in 0..4 {
        assert!(send(&rig.dispatcher).await);
    }
    assert_eq!(gateway.shares("routed"), ["solar-2=0.290"]);
    for id in ["unreadable", "nul"] {
        assert_eq!(status(&database, id).await, "partially_dispatched");
        assert!(commands(&database, id).await.is_empty());
    }
    assert_eq!(status(&database, "normal").await, "dispatched");
    assert_eq!(gateway.shares("normal").len(), 2);
}

#[tokio::test]
async fn stops_new_sends_on_fence_stop_and_deadline() {
    let database = Database::migrated().await;
    reset(&database).await;
    many_assets(&database, 20).await;
    instruct(&database, "i-1", "200.000", "{}").await;
    let leader = leading(&database).await;
    let gateway = Gateway::with(|_, _| (200, Duration::ZERO), 0).await;
    let clock = ManualClock::new();
    let table = MemoryTable::default();
    let lease = lease(&table, "site-a", &clock);
    let options = Options {
        clock: clock.clock(),
        ..support::options(&gateway.url)
    };
    let fenced = rig(&leader, Some(lease), options);
    assert!(!send(&fenced.dispatcher).await, "sent before the lease");
    fenced.dispatcher.renew_lease().await.unwrap();
    let task = {
        let dispatcher = fenced.dispatcher.clone();
        tokio::spawn(async move { send(&dispatcher).await })
    };
    eventually("a full window", async || gateway.count() == 8).await;
    clock.advance(11);
    fenced.dispatcher.fence_if_stale().await.unwrap();
    gateway.permits.add_permits(1000);
    assert!(task.await.unwrap());
    assert_eq!(gateway.count(), 8);
    assert_eq!(status(&database, "i-1").await, "dispatching");
    let rows = commands(&database, "i-1").await;
    assert_eq!(rows.len(), 20);
    assert!(rows.iter().all(|(_, status)| status == "pending"));

    reset(&database).await;
    many_assets(&database, 10).await;
    instruct(&database, "i-1", "100.000", "{}").await;
    let leader = leading(&database).await;
    let gateway = Gateway::with(|_, _| (200, Duration::ZERO), 0).await;
    let stopped = rig(&leader, None, support::options(&gateway.url));
    let stop = CancellationToken::new();
    let task = {
        let (dispatcher, stop) = (stopped.dispatcher.clone(), stop.clone());
        let deadline = Instant::now() + Duration::from_secs(30);
        tokio::spawn(async move { dispatcher.dispatch_next(deadline, &stop, &[]).await })
    };
    eventually("a full window", async || gateway.count() == 8).await;
    stop.cancel();
    gateway.permits.add_permits(1000);
    assert!(task.await.unwrap().unwrap().is_some());
    let rows = commands(&database, "i-1").await;
    let acked = rows.iter().filter(|(_, status)| status == "acked").count();
    assert_eq!((gateway.count(), acked), (8, 8));
    assert_eq!(status(&database, "i-1").await, "dispatching");
    assert!(send(&stopped.dispatcher).await);
    assert_eq!(gateway.count(), 10);
    assert_eq!(status(&database, "i-1").await, "dispatched");
    leader.release(None).await;

    reset(&database).await;
    many_assets(&database, 20).await;
    instruct(&database, "i-1", "200.000", "{}").await;
    let leader = leading(&database).await;
    let gateway =
        Gateway::new(|number, _| (200, Duration::from_millis(1000 + 100 * (number as u64 % 8))))
            .await;
    let late = rig(&leader, None, support::options(&gateway.url));
    let deadline = Instant::now() + Duration::from_secs(1);
    let stop = CancellationToken::new();
    assert!(
        late.dispatcher
            .dispatch_next(deadline, &stop, &[])
            .await
            .unwrap()
            .is_some()
    );
    let rows = commands(&database, "i-1").await;
    let acked = rows.iter().filter(|(_, status)| status == "acked").count();
    assert_eq!((acked, rows.len()), (gateway.count(), 20));
    assert!(acked > 0 && acked < 20 && leader.generation() != 0);
    assert!(send(&late.dispatcher).await);
    let mut ids: Vec<_> = gateway
        .all()
        .iter()
        .map(|body| body["command_id"].to_string())
        .collect();
    ids.sort();
    ids.dedup();
    assert_eq!((ids.len(), gateway.count()), (20, 20));
    assert_eq!(status(&database, "i-1").await, "dispatched");
}

#[tokio::test]
async fn ranks_plants_and_records_exclusions() {
    let database = Database::migrated().await;
    for (keys, shares, exclusions) in [
        (
            "{}",
            vec!["solar-1=10.000", "solar-2=15.000"],
            json!([["solar-4", ["no_telemetry"]]]),
        ),
        (
            r#"{"routing_keys":["solar-3","solar-2"]}"#,
            vec!["solar-2=20.000", "solar-3=5.000"],
            json!([]),
        ),
    ] {
        reset(&database).await;
        ranked_plants(&database).await;
        instruct(&database, "i-1", "25.000", keys).await;
        let leader = leading(&database).await;
        let gateway = Gateway::ok().await;
        let options = Options {
            control_events: true,
            ..ranked(&gateway.url)
        };
        let rig = rig(&leader, None, options);
        assert!(send(&rig.dispatcher).await);
        assert_eq!(gateway.shares("i-1"), shares);
        let sql = "SELECT allocation_mode FROM jammy.instructions";
        assert_eq!(one::<String>(&database, sql, &[]).await, "ranking");
        let sql = "SELECT coalesce(json_agg(json_build_array(asset_id, reasons)), '[]')
            FROM jammy.allocation_exclusions";
        assert_eq!(one::<Value>(&database, sql, &[]).await, exclusions);
        let allocated = events(&database, "instruction.allocated").await;
        assert_eq!(allocated.len(), 1);
        assert_eq!(allocated[0][5]["allocation_mode"], "ranking");
        assert_eq!(
            allocated[0][5]["exclusions"].as_array().unwrap().len(),
            exclusions.as_array().unwrap().len()
        );
        assert_eq!(events(&database, "ranking.updated").await.len(), 1);
        leader.release(None).await;
    }

    for target in ["25", "100"] {
        reset(&database).await;
        ranked_plants(&database).await;
        let both = r#"{"routing_keys":["solar-1","solar-2"]}"#;
        instruct(&database, "first", target, both).await;
        instruct(&database, "second", "25.000", "{}").await;
        instruct(&database, "waiting", "25.000", "{}").await;
        let leader = leading(&database).await;
        let gateway = Gateway::ok().await;
        let patient = rig(&leader, None, ranked(&gateway.url));
        assert!(send(&patient.dispatcher).await);
        assert!(send(&patient.dispatcher).await);
        assert_eq!(gateway.shares("second"), ["solar-3=25.000"]);
        assert!(send(&patient.dispatcher).await);
        assert_eq!(status(&database, "waiting").await, "accepted");
        assert!(commands(&database, "waiting").await.is_empty());
        let sql = "SELECT count(*) FROM jammy.allocation_exclusions
            WHERE instruction_id = 'waiting' AND 'active_curtailment' = ANY(reasons)";
        assert_eq!(one::<i64>(&database, sql, &[]).await, 3);

        let impatient = rig(
            &leader,
            None,
            Options {
                min_remaining: Duration::from_secs(3600),
                control_events: true,
                ..ranked(&gateway.url)
            },
        );
        assert!(send(&impatient.dispatcher).await);
        assert_eq!(status(&database, "waiting").await, "expired");
        assert_eq!(events(&database, "instruction.status").await.len(), 1);
        leader.release(None).await;
    }
}

#[tokio::test]
async fn a_ranked_claim_rolls_back_when_fenced() {
    let database = Database::migrated().await;
    for lost in ["generation", "epoch", "freshness"] {
        reset(&database).await;
        ranked_plants(&database).await;
        instruct(&database, "i-1", "25.000", "{}").await;
        let leader = leading(&database).await;
        let clock = ManualClock::new();
        let table = MemoryTable::held("site-a", 4, FAR_FUTURE);
        let options = Options {
            control_events: true,
            clock: clock.clock(),
            ..ranked("http://127.0.0.1:1")
        };
        let rig = rig(&leader, Some(lease(&table, "site-a", &clock)), options);
        rig.dispatcher.renew_lease().await.unwrap();
        assert!(rig.dispatcher.lease_state().active);
        match lost {
            "generation" => {
                let sql = "UPDATE jammy.leader_generation SET generation = generation + 1";
                database.execute(sql).await;
            }
            "epoch" => {
                let sql = "UPDATE jammy.site_lease_state SET epoch = 5";
                database.execute(sql).await;
            }
            _ => {
                let third = clock.calls.load(Ordering::SeqCst) + 3;
                clock.jump_at.store(third, Ordering::SeqCst);
            }
        }
        assert!(!send(&rig.dispatcher).await, "{lost}");
        rig.dispatcher.refresh_ranking().await.unwrap();
        assert_eq!(status(&database, "i-1").await, "accepted");
        for table in [
            "commands",
            "curtailment_ranking",
            "allocation_exclusions",
            "control_events",
        ] {
            let sql = format!("SELECT count(*) FROM jammy.{table}");
            assert_eq!(one::<i64>(&database, &sql, &[]).await, 0, "{lost} {table}");
        }
        leader.release(None).await;
    }
}

#[tokio::test]
async fn records_control_events_and_expiry() {
    let database = Database::migrated().await;
    for enabled in [true, false] {
        reset(&database).await;
        instruct(&database, "i-1", "25.000", "{}").await;
        let leader = leading(&database).await;
        let generation = leader.generation();
        let gateway = Gateway::ok().await;
        let options = Options {
            control_events: enabled,
            ..options(&gateway.url)
        };
        let rig = rig(&leader, None, options);
        assert!(send(&rig.dispatcher).await);
        let mut seen = events(&database, "").await;
        if enabled {
            let id = commands(&database, "i-1").await[0].0.clone();
            for name in ["sent_at", "acked_at"] {
                let value = seen[1][5].as_object_mut().unwrap().remove(name).unwrap();
                assert!(value.as_str().unwrap().ends_with('Z'));
            }
            let event = |kind: &str, data| json!([kind, "site-a", "i-1", generation, 0, data]);
            let command =
                json!({"asset_id": "solar-1", "command_id": id, "reduction_kw": "25.000"});
            let mut result = command.clone();
            result["status"] = json!("acked");
            assert_eq!(
                seen,
                [
                    event(
                        "instruction.allocated",
                        json!({"allocation_mode": "proportional", "commands": [command],
                            "exclusions": []})
                    ),
                    event("command.result", result),
                    event(
                        "instruction.status",
                        json!({"previous_status": "dispatching", "status": "dispatched"})
                    ),
                ]
            );
        } else {
            assert!(seen.is_empty());
        }

        database
            .execute("TRUNCATE jammy.control_events, jammy.instructions CASCADE")
            .await;
        let states = [
            "accepted",
            "dispatching",
            "dispatched",
            "partially_dispatched",
            "expired",
        ];
        for state in states {
            instruct(&database, state, "25.000", "{}").await;
            let client = database.pool.get().await.unwrap();
            let sql = "UPDATE jammy.instructions SET status = $1, valid_until = now()
                WHERE instruction_id = $1";
            client.execute(sql, &[&state]).await.unwrap();
        }
        instruct(&database, "current", "25.000", "{}").await;
        rig.dispatcher.expire().await.unwrap();
        rig.dispatcher.expire().await.unwrap();
        for state in states {
            let expected = match state {
                "accepted" | "dispatching" => "expired",
                other => other,
            };
            assert_eq!(status(&database, state).await, expected);
        }
        assert_eq!(status(&database, "current").await, "accepted");
        let mut seen = events(&database, "").await;
        seen.sort_by_key(|event| event[2].to_string());
        let expected = ["accepted", "dispatching"].map(|state| {
            json!(["instruction.status", "site-a", state, generation, 0,
                {"previous_status": state, "status": "expired"}])
        });
        let expected = if enabled { expected.to_vec() } else { vec![] };
        assert_eq!(seen, expected);
        leader.release(None).await;
    }
}

#[tokio::test]
async fn a_superseded_result_is_not_recorded() {
    let database = Database::migrated().await;
    reset(&database).await;
    instruct(&database, "i-1", "25.000", "{}").await;
    let leader = leading(&database).await;
    let gateway = Gateway::with(|_, _| (200, Duration::ZERO), 0).await;
    let options = Options {
        control_events: true,
        ..options(&gateway.url)
    };
    let rig = rig(&leader, None, options);
    let task = {
        let dispatcher = rig.dispatcher.clone();
        tokio::spawn(async move { send(&dispatcher).await })
    };
    eventually("a send", async || gateway.count() == 1).await;
    database
        .execute("UPDATE jammy.commands SET generation = generation + 1")
        .await;
    gateway.permits.add_permits(1);
    assert!(task.await.unwrap());
    assert!(events(&database, "command.result").await.is_empty());
    assert!(events(&database, "instruction.status").await.is_empty());
}

#[tokio::test]
async fn sends_share_one_leader_connection() {
    let database = Database::migrated().await;
    reset(&database).await;
    many_assets(&database, 64).await;
    instruct(&database, "i-1", "640.000", "{}").await;
    let leader = leading(&database).await;
    let active = Arc::new(AtomicUsize::new(0));
    let gateway = {
        let active = active.clone();
        Gateway::new(move |_, _| {
            active.fetch_add(1, Ordering::SeqCst);
            (200, Duration::from_millis(100))
        })
        .await
    };
    let rig = rig(&leader, None, options(&gateway.url));
    let started = Instant::now();
    assert!(send(&rig.dispatcher).await);
    assert!(started.elapsed() < Duration::from_millis(2500));
    assert_eq!(active.load(Ordering::SeqCst), 64);
    assert_eq!(status(&database, "i-1").await, "dispatched");
}
