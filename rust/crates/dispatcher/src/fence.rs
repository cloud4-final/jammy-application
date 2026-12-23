use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use anyhow::Result;
use deadpool_postgres::Transaction;

use crate::dispatch::Dispatcher;
use crate::leader::Parameters;
use crate::lease::State;

#[derive(Clone, Copy, Default)]
struct Published {
    generation: i64,
    renewal: Option<Instant>,
    state: State,
    lost: bool,
    fenced: bool,
}

#[derive(Default)]
pub(crate) struct Fence {
    published: Mutex<Published>,
    publication: tokio::sync::Mutex<()>,
}

impl Fence {
    fn lock(&self) -> MutexGuard<'_, Published> {
        self.published
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Dispatcher {
    pub fn lease_state(&self) -> State {
        let generation = self.leader.generation();
        if generation == 0 {
            return State::default();
        }
        if self.lease.is_none() {
            return State {
                active: true,
                epoch: 0,
            };
        }
        let published = *self.fence.lock();
        let active = published.state.active
            && published.generation == generation
            && self.renewal_fresh(&published);
        State {
            active,
            epoch: published.state.epoch,
        }
    }

    fn renewal_fresh(&self, published: &Published) -> bool {
        let Some((lease, renewal)) = self.lease.as_ref().zip(published.renewal) else {
            return false;
        };
        !published.lost && (self.clock)().saturating_duration_since(renewal) < lease.fence()
    }

    pub async fn renew_lease(&self) -> Result<()> {
        let generation = self.leader.generation();
        let Some(lease) = self.lease.as_ref().filter(|_| generation != 0) else {
            return Ok(());
        };
        let new_generation = self.fence.lock().generation != generation;
        let (state, renewal) = match lease.tick(new_generation).await {
            Ok(observed) => observed,
            Err(error) => {
                if new_generation {
                    self.leader.release(Some(generation)).await;
                }
                return Err(error);
            }
        };
        let _publication = self.fence.publication.lock().await;
        if generation != self.leader.generation() {
            return Ok(());
        }
        if !state.active {
            tracing::warn!(epoch = state.epoch, generation, "Site lease lost");
            self.instruments.transition("lease_lost");
            self.fence.lock().lost = true;
            self.fence_stale().await?;
            self.leader.release(Some(generation)).await;
            return Ok(());
        }
        let mut published = *self.fence.lock();
        if published.generation == generation && !self.renewal_fresh(&published) {
            return self.fence_stale().await;
        }
        let steady = published.generation == generation && published.state == state;
        if steady {
            published.renewal = renewal;
        } else if published.generation != generation || published.renewal != renewal {
            published = Published {
                generation,
                renewal,
                state: State {
                    active: false,
                    epoch: state.epoch,
                },
                lost: false,
                fenced: false,
            };
        }
        *self.fence.lock() = published;
        if !self.renewal_fresh(&published) {
            return self.fence_stale().await;
        }
        let stored = self.publish(&published, false).await;
        if steady {
            if !matches!(stored, Ok(true)) {
                self.fence.lock().state.active = false;
            }
            return stored.map(drop);
        }
        if stored? {
            self.fence.lock().state = state;
            tracing::info!(epoch = state.epoch, generation, "Site lease acquired");
            self.instruments.transition("lease_acquired");
        }
        Ok(())
    }

    pub async fn fence_if_stale(&self) -> Result<()> {
        let _publication = self.fence.publication.lock().await;
        self.fence_stale().await
    }

    async fn fence_stale(&self) -> Result<()> {
        let generation = self.leader.generation();
        let published = {
            let mut published = self.fence.lock();
            if published.renewal.is_none()
                || generation == 0
                || published.generation != generation
                || published.fenced
                || self.renewal_fresh(&published)
            {
                return Ok(());
            }
            published.state.active = false;
            *published
        };
        self.publish(&published, true).await?;
        self.fence.lock().fenced = true;
        tracing::warn!(
            epoch = published.state.epoch,
            generation,
            "Site lease fenced"
        );
        self.instruments.transition("lease_fenced");
        self.leader.release(Some(generation)).await;
        Ok(())
    }

    async fn publish(&self, published: &Published, fenced: bool) -> Result<bool> {
        let age = published.renewal.map_or(0.0, |renewal| {
            (self.clock)()
                .saturating_duration_since(renewal)
                .as_secs_f64()
        });
        let parameters: Parameters<'_> = &[
            &self.site_id,
            &!fenced,
            &published.state.epoch,
            &fenced,
            &age,
        ];
        let sql = include_str!("sql/publish_lease.sql");
        let stored = self.leader.execute(published.generation, sql, parameters);
        Ok(stored.await? == 1)
    }

    pub(crate) async fn enter_fenced(
        &self,
        transaction: &Transaction<'_>,
        owner: (i64, i64),
    ) -> Result<bool> {
        transaction
            .batch_execute("SET LOCAL statement_timeout = '1s'")
            .await?;
        self.fenced_by(transaction, owner).await
    }

    pub(crate) async fn fenced_by(
        &self,
        transaction: &Transaction<'_>,
        (generation, epoch): (i64, i64),
    ) -> Result<bool> {
        let sql = "SELECT generation FROM jammy.leader_generation
            WHERE name = $1 AND generation = $2 FOR SHARE";
        let statement = transaction.prepare_cached(sql).await?;
        let parameters: Parameters<'_> = &[&self.leader.name(), &generation];
        if transaction
            .query_opt(&statement, parameters)
            .await?
            .is_none()
        {
            return Ok(false);
        }
        if let Some(lease) = &self.lease {
            let sql = "SELECT epoch FROM jammy.site_lease_state
                WHERE site_id = $1 AND epoch = $2 AND holder AND NOT fenced
                  AND renewed_at > clock_timestamp() - make_interval(secs => $3)
                FOR SHARE";
            let statement = transaction.prepare_cached(sql).await?;
            let parameters: Parameters<'_> = &[&self.site_id, &epoch, &lease.fence().as_secs_f64()];
            if transaction
                .query_opt(&statement, parameters)
                .await?
                .is_none()
            {
                return Ok(false);
            }
        }
        let state = self.lease_state();
        Ok(state.active && state.epoch == epoch && self.leader.generation() == generation)
    }
}
