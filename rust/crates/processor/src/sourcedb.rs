use anyhow::Result;
use chrono::{DateTime, Utc};
use deadpool_postgres::Object;

use crate::fold::Event;
use crate::store::Store;

const CURSOR: &str = "
SELECT ingest_xid::text, event_id, profile, routing_key, event_time, primary_value, received_at
FROM jammy.raw_events
WHERE (ingest_xid, event_id) > ($1::text::xid8, $2)
  AND ingest_xid < pg_snapshot_xmin(pg_current_snapshot())
ORDER BY raw_events.ingest_xid, event_id LIMIT $3";

type Polled = (Vec<Event>, Option<DateTime<Utc>>);

pub async fn poll(store: &Store, limit: usize) -> Result<(usize, Option<DateTime<Utc>>)> {
    let mut client = store.acquire().await?;
    let result = tokio::time::timeout(store.tx_timeout, read(store, &mut client, limit)).await;
    let (events, received) = store.settle(client, result)?;
    store.coalesce_latest(&events);
    Ok((events.len(), received))
}

async fn read(store: &Store, client: &mut Object, limit: usize) -> Result<Polled> {
    let tx = store.begin(client).await?;
    tx.execute(
        "INSERT INTO jammy.consumer_cursor (consumer, last_xid, last_event_id)
         VALUES ($1, '0', '') ON CONFLICT DO NOTHING",
        &[&store.consumer],
    )
    .await?;
    let cursor = tx
        .query_one(
            "SELECT last_xid::text, last_event_id
             FROM jammy.consumer_cursor WHERE consumer = $1 FOR UPDATE",
            &[&store.consumer],
        )
        .await?;
    let (xid, event_id): (String, String) = (cursor.get(0), cursor.get(1));
    let query = tx.prepare_cached(CURSOR).await?;
    let rows = tx
        .query(&query, &[&xid, &event_id, &(limit as i64)])
        .await?;
    let events: Vec<Event> = rows
        .iter()
        .map(|row| Event {
            profile: row.get(2),
            routing_key: row.get(3),
            time: row.get(4),
            value: row.get(5),
            soc_pct: None,
        })
        .collect();
    let mut received = None;
    if let Some(last) = rows.last() {
        received = Some(last.get(6));
        store.apply(&tx, events.iter()).await?;
        let (xid, event_id): (&str, &str) = (last.get(0), last.get(1));
        tx.execute(
            "UPDATE jammy.consumer_cursor SET last_xid = $2::text::xid8, last_event_id = $3
             WHERE consumer = $1",
            &[&store.consumer, &xid, &event_id],
        )
        .await?;
    }
    store.finish(tx).await?;
    Ok((events, received))
}
