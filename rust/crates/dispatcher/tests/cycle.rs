mod support;

use std::time::Duration;

use dispatcher::cycle::{Cycle, Settings};
use dispatcher::dispatch::Options;
use serde_json::{Value, json};
use support::*;
use testkit::Database;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const POLL: Duration = Duration::from_millis(10);

fn cycle(rig: &Rig, timeout: Duration) -> Cycle {
    Cycle::new(
        rig.leader.clone(),
        rig.dispatcher.clone(),
        rig.instruments.clone(),
        Settings {
            poll: POLL,
            timeout,
            grace: Duration::from_secs(120),
            tolerance: "0.05".into(),
        },
    )
}

fn value(rig: &Rig, series: &str) -> f64 {
    let series = format!("jammy_dispatcher_{series}");
    samples(&rig.metrics).get(&series).copied().unwrap_or(0.0)
}

#[tokio::test]
async fn an_error_releases_leadership_only_when_it_must() {
    let database = Database::migrated().await;
    let stop = CancellationToken::new();
    let raise = "CREATE FUNCTION jammy.refuse() RETURNS trigger LANGUAGE plpgsql
        AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
        CREATE TRIGGER refuse BEFORE UPDATE ON jammy.instructions
            FOR EACH ROW WHEN (NEW.status = 'expired') EXECUTE FUNCTION jammy.refuse()";
    let calm = "DROP TRIGGER refuse ON jammy.instructions; DROP FUNCTION jammy.refuse()";
    for (stage, fail, restore, kept) in [
        ("expire", raise, calm, true),
        (
            "pending",
            "ALTER TABLE jammy.instructions ALTER received_at TYPE text",
            "ALTER TABLE jammy.instructions ALTER received_at TYPE timestamptz
                USING received_at::timestamptz",
            true,
        ),
        (
            "compliance",
            "ALTER TABLE jammy.compliance RENAME TO hidden",
            "ALTER TABLE jammy.hidden RENAME TO compliance",
            true,
        ),
        (
            "ranking",
            "ALTER TABLE jammy.incidents RENAME TO hidden",
            "ALTER TABLE jammy.hidden RENAME TO incidents",
            true,
        ),
        (
            "dispatch",
            "ALTER TABLE jammy.commands RENAME TO hidden",
            "ALTER TABLE jammy.hidden RENAME TO commands",
            false,
        ),
        (
            "acquire",
            "ALTER TABLE jammy.leader_generation RENAME TO hidden",
            "ALTER TABLE jammy.hidden RENAME TO leader_generation",
            false,
        ),
    ] {
        reset(&database).await;
        if stage == "dispatch" || stage == "expire" {
            instruct(&database, "i-1", "25.000", "{}").await;
        }
        if stage == "expire" {
            let sql = "UPDATE jammy.instructions SET valid_until = now()";
            database.execute(sql).await;
        }
        database.execute(fail).await;
        let gateway = Gateway::ok().await;
        let options = match stage {
            "ranking" => ranked(&gateway.url),
            _ => options(&gateway.url),
        };
        let rig = rig(&candidate(&database.pool, "a"), None, options);
        let mut cycle = cycle(&rig, Duration::from_secs(30));
        let delay = cycle.cycle(&stop).await;
        assert_eq!(delay, Duration::from_secs(1), "{stage}");
        let errors = value(&rig, &format!("cycle_errors_total{{stage=\"{stage}\"}}"));
        assert_eq!(errors, 1.0, "{stage}");
        assert_eq!(rig.leader.generation() != 0, kept, "{stage}");
        assert_eq!(value(&rig, "is_leader"), f64::from(u8::from(kept)));
        assert_eq!(value(&rig, "lease_active"), f64::from(u8::from(kept)));
        database.execute(restore).await;
        assert_eq!(cycle.cycle(&stop).await, POLL, "{stage}");
        assert_eq!(value(&rig, "is_leader"), 1.0);
        let acquired = value(&rig, "leader_transitions_total{kind=\"acquired\"}");
        let expected = match stage {
            "dispatch" => 2.0,
            _ => 1.0,
        };
        assert_eq!(acquired, expected, "{stage}");
        rig.leader.release(None).await;
    }
}

#[tokio::test]
async fn dispatches_a_backlog_in_one_cycle() {
    let database = Database::migrated().await;
    reset(&database).await;
    for index in 0..105 {
        instruct(&database, &format!("i-{index}"), "1.000", "{}").await;
    }
    let gateway = Gateway::ok().await;
    let rig = rig(&candidate(&database.pool, "a"), None, options(&gateway.url));
    let stop = CancellationToken::new();
    let mut cycle = cycle(&rig, Duration::from_secs(60));
    cycle.cycle(&stop).await;
    assert_eq!(gateway.count(), 100);
    assert_eq!(value(&rig, "pending_instructions"), 5.0);
    assert!(value(&rig, "oldest_pending_seconds") > 0.0);
    stop.cancel();
    cycle.cycle(&stop).await;
    assert_eq!(gateway.count(), 100);
    assert_eq!(value(&rig, "pending_instructions"), 0.0);
    cycle.cycle(&CancellationToken::new()).await;
    assert_eq!(gateway.count(), 105);
    assert_eq!(value(&rig, "oldest_pending_seconds"), 0.0);
    let second = support::rig(&candidate(&database.pool, "b"), None, options(&gateway.url));
    let mut standby = support_cycle(&second);
    assert_eq!(standby.cycle(&CancellationToken::new()).await, POLL);
    assert_eq!(value(&second, "is_leader"), 0.0);
}

#[tokio::test]
async fn a_blocked_instruction_does_not_stop_the_cycle() {
    let database = Database::migrated().await;
    reset(&database).await;
    ranked_plants(&database).await;
    let only = |asset: &str| json!({ "routing_keys": [asset] }).to_string();
    instruct(&database, "first", "25.000", &only("solar-1")).await;
    instruct(&database, "waiting", "25.000", &only("solar-1")).await;
    instruct(&database, "ready", "5.000", &only("solar-2")).await;
    let gateway = Gateway::ok().await;
    let options = ranked(&gateway.url);
    let rig = rig(&candidate(&database.pool, "a"), None, options);
    support_cycle(&rig).cycle(&CancellationToken::new()).await;
    for (id, want) in [
        ("first", "partially_dispatched"),
        ("waiting", "accepted"),
        ("ready", "dispatched"),
    ] {
        assert_eq!(status(&database, id).await, want, "{id}");
    }
    assert_eq!(value(&rig, "pending_instructions"), 1.0);
}

fn support_cycle(rig: &Rig) -> Cycle {
    cycle(rig, Duration::from_secs(30))
}

#[tokio::test]
async fn an_exhausted_deadline_keeps_leadership() {
    let database = Database::migrated().await;
    reset(&database).await;
    instruct(&database, "i-1", "25.000", "{}").await;
    let gateway = Gateway::new(|_, _| (200, Duration::from_millis(1500))).await;
    let rig = rig(&candidate(&database.pool, "a"), None, options(&gateway.url));
    let mut cycle = cycle(&rig, Duration::from_secs(1));
    let stop = CancellationToken::new();
    assert_eq!(cycle.cycle(&stop).await, POLL);
    let generation = rig.leader.generation();
    assert_ne!(generation, 0);
    assert_eq!(commands(&database, "i-1").await[0].1, "acked");
    cycle.cycle(&stop).await;
    assert_eq!(status(&database, "i-1").await, "dispatched");
    assert_eq!(rig.leader.generation(), generation);
    assert_eq!(gateway.count(), 1);

    let locker = database.pool.get().await.unwrap();
    locker
        .batch_execute("BEGIN; LOCK TABLE jammy.instructions")
        .await
        .unwrap();
    let started = Instant::now();
    assert_eq!(cycle.cycle(&stop).await, Duration::from_secs(1));
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(rig.leader.generation(), 0);
    locker.batch_execute("ROLLBACK").await.unwrap();
}

#[tokio::test]
async fn judges_compliance_once() {
    let database = Database::migrated().await;
    reset(&database).await;
    database
        .execute(
            "INSERT INTO jammy.instructions
                (instruction_id, body, body_sha256, target_reduction_kw, valid_from, valid_until,
                 status, source)
             SELECT asset, '{}', '', 10,
                date_trunc('minute', now()) - interval '10 minutes' + interval '15 seconds',
                date_trunc('minute', now()) - interval '1 minute', 'dispatched', 'https'
             FROM unnest('{met,not_met,no_data}'::text[]) AS asset;
             INSERT INTO jammy.commands
                (command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status)
             SELECT gen_random_uuid(), instruction_id, instruction_id, 10, 1, 0, 'acked'
             FROM jammy.instructions;
             SELECT jammy.ensure_partitions(interval '1 hour');
             INSERT INTO jammy.summary_1m (profile, routing_key, minute, count, sum, min, max)
             SELECT 'solar', asset, date_trunc('minute', now()) + offs * interval '1 minute',
                2, value * 2, value, value
             FROM (VALUES ('met', -11, 40), ('met', -8, 10), ('met', -7, 30.5),
                ('not_met', -11, 40), ('not_met', -8, 10), ('not_met', -7, 30.6),
                ('no_data', -11, 40), ('no_data', -8, 10)) AS samples (asset, offs, value)",
        )
        .await;
    let rig = rig(
        &candidate(&database.pool, "a"),
        None,
        Options {
            ..options("http://127.0.0.1:1")
        },
    );
    let mut cycle = support_cycle(&rig);
    let stop = CancellationToken::new();
    cycle.cycle(&stop).await;
    cycle.cycle(&stop).await;
    for verdict in ["met", "not_met", "no_data"] {
        let series = format!("compliance_total{{result=\"{verdict}\"}}");
        assert_eq!(value(&rig, &series), 1.0, "{verdict}");
    }
    let sql = "SELECT json_object_agg(asset_id, json_build_array(verdict, expected_kw::text,
        observed_reduction_kw::text)) FROM jammy.compliance";
    assert_eq!(
        one::<Value>(&database, sql, &[]).await,
        json!({
            "met": ["met", "10.000", "9.500"],
            "not_met": ["not_met", "10.000", "9.400"],
            "no_data": ["no_data", "10.000", "0.000"],
        })
    );
}
