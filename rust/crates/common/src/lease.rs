use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::Utc;
use serde_json::{Value, json};
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::config::lookup;

pub struct Election {
    pub namespace: String,
    pub lease: String,
}

impl Election {
    pub fn load() -> Result<Option<Self>> {
        let needed = |name: &str| match lookup(name, "")? {
            value if value.is_empty() => {
                bail!("{name} is required when LEADER_ELECTION=kubernetes")
            }
            value => Ok(value),
        };
        match lookup("LEADER_ELECTION", "disabled")?.as_str() {
            "disabled" => Ok(None),
            "kubernetes" => Ok(Some(Self {
                lease: needed("LEADER_ELECTION_LEASE")?,
                namespace: needed("POD_NAMESPACE")?,
            })),
            _ => bail!("invalid LEADER_ELECTION"),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Timing {
    pub lease: Duration,
    pub renew: Duration,
    pub retry: Duration,
}

pub const TIMING: Timing = Timing {
    lease: Duration::from_secs(15),
    renew: Duration::from_secs(10),
    retry: Duration::from_secs(2),
};

#[async_trait]
pub trait LeaseApi: Send + Sync {
    async fn get(&self) -> Result<Option<Value>>;
    async fn create(&self, spec: Value) -> Result<Value>;
    async fn update(&self, lease: Value) -> Result<Value>;
}

pub struct Elector<A> {
    pub api: A,
    pub identity: String,
    pub timing: Timing,
    pub leader: Arc<Mutex<String>>,
    observed: Option<(Value, Instant)>,
}

fn holder(spec: &Value) -> &str {
    spec["holderIdentity"].as_str().unwrap_or_default()
}

fn micros() -> Value {
    json!(Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
}

impl<A: LeaseApi> Elector<A> {
    pub fn new(api: A, identity: &str, timing: Timing) -> Self {
        Self {
            api,
            identity: identity.to_owned(),
            timing,
            leader: Arc::default(),
            observed: None,
        }
    }

    fn observe(&mut self, spec: &Value) -> Instant {
        holder(spec).clone_into(&mut self.leader.lock().expect("leader lock"));
        match &self.observed {
            Some((known, at)) if known == spec => *at,
            _ => {
                let now = Instant::now();
                self.observed = Some((spec.clone(), now));
                now
            }
        }
    }

    fn claim(&self, spec: &mut Value) {
        let now = micros();
        if holder(spec) != self.identity {
            spec["leaseTransitions"] = json!(spec["leaseTransitions"].as_i64().unwrap_or(0) + 1);
            spec["acquireTime"] = now.clone();
        }
        spec["holderIdentity"] = json!(self.identity);
        spec["leaseDurationSeconds"] = json!(self.timing.lease.as_secs());
        spec["renewTime"] = now;
    }

    async fn hold(&mut self) -> Result<bool> {
        let Some(mut lease) = self.api.get().await? else {
            let now = micros();
            let spec = json!({
                "holderIdentity": self.identity,
                "leaseDurationSeconds": self.timing.lease.as_secs(),
                "acquireTime": now,
                "renewTime": now,
                "leaseTransitions": 0,
            });
            let created = self.api.create(spec).await?;
            self.observe(&created["spec"]);
            return Ok(true);
        };
        let seen = self.observe(&lease["spec"]);
        let spec = &lease["spec"];
        let valid = Duration::from_secs(spec["leaseDurationSeconds"].as_u64().unwrap_or(0));
        let other = !holder(spec).is_empty() && holder(spec) != self.identity;
        if other && seen + valid > Instant::now() {
            return Ok(false);
        }
        self.claim(&mut lease["spec"]);
        let updated = self.api.update(lease).await?;
        self.observe(&updated["spec"]);
        Ok(true)
    }

    async fn acquire(&mut self) {
        loop {
            match timeout(self.timing.renew, self.hold()).await {
                Ok(Ok(true)) => return,
                Ok(Ok(false)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(error = format!("{error:#}"), "lease acquire failed");
                }
                Err(_) => tracing::warn!(error = "timed out", "lease acquire failed"),
            }
            sleep(self.timing.retry.mul_f64(rand::random_range(1.0..2.2))).await;
        }
    }

    async fn renew(&mut self) {
        let mut deadline = Instant::now() + self.timing.renew;
        loop {
            sleep_until(deadline.min(Instant::now() + self.timing.retry)).await;
            let started = Instant::now();
            match timeout_at(deadline, self.hold()).await {
                Ok(Ok(true)) => deadline = started + self.timing.renew,
                Ok(Ok(false)) => return,
                Ok(Err(error)) => {
                    tracing::warn!(error = format!("{error:#}"), "lease renew failed");
                }
                Err(_) => return,
            }
        }
    }

    async fn release(&self) -> Result<()> {
        if let Some(mut lease) = self.api.get().await?
            && holder(&lease["spec"]) == self.identity
        {
            let now = micros();
            lease["spec"]["holderIdentity"] = json!("");
            lease["spec"]["leaseDurationSeconds"] = json!(1);
            lease["spec"]["acquireTime"] = now.clone();
            lease["spec"]["renewTime"] = now;
            self.api.update(lease).await?;
        }
        Ok(())
    }

    pub async fn run(&mut self, stop: &CancellationToken, mut work: impl AsyncFnMut()) {
        while !stop.is_cancelled() {
            tokio::select! {
                () = stop.cancelled() => return,
                () = self.acquire() => {}
            }
            tracing::info!(identity = self.identity, "leadership acquired");
            tokio::select! {
                () = work() => {}
                () = self.renew() => {}
            }
            tracing::info!(identity = self.identity, "leadership ended");
            match timeout(self.timing.retry, self.release()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(error = format!("{error:#}"), "lease release failed");
                }
                Err(_) => tracing::warn!(error = "timed out", "lease release failed"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicI32, Ordering::SeqCst};

    use tokio::task::LocalSet;

    use super::*;

    #[derive(Default)]
    struct Server {
        lease: Mutex<Option<Value>>,
        version: AtomicI32,
    }

    #[derive(Clone)]
    struct Link {
        server: Arc<Server>,
        down: Arc<AtomicBool>,
    }

    impl Server {
        fn store(&self, mut lease: Value) -> Value {
            let version = self.version.fetch_add(1, SeqCst) + 1;
            lease["metadata"]["resourceVersion"] = json!(version.to_string());
            *self.lease.lock().unwrap() = Some(lease.clone());
            lease
        }

        fn holder(&self) -> String {
            let lease = self.lease.lock().unwrap();
            lease
                .as_ref()
                .map(|lease| holder(&lease["spec"]).to_owned())
                .unwrap_or_default()
        }

        fn link(self: &Arc<Self>) -> Link {
            Link {
                server: self.clone(),
                down: Arc::default(),
            }
        }
    }

    impl Link {
        async fn call(&self) -> Result<()> {
            sleep(Duration::from_millis(5)).await;
            if self.down.load(SeqCst) {
                bail!("api server unreachable");
            }
            Ok(())
        }
    }

    #[async_trait]
    impl LeaseApi for Link {
        async fn get(&self) -> Result<Option<Value>> {
            self.call().await?;
            Ok(self.server.lease.lock().unwrap().clone())
        }

        async fn create(&self, spec: Value) -> Result<Value> {
            self.call().await?;
            if self.server.lease.lock().unwrap().is_some() {
                bail!("already exists");
            }
            let labels = json!({"labels": {"keep": "me"}});
            Ok(self.server.store(json!({"metadata": labels, "spec": spec})))
        }

        async fn update(&self, lease: Value) -> Result<Value> {
            self.call().await?;
            let current = self.server.lease.lock().unwrap().clone().unwrap();
            if current["metadata"] != lease["metadata"] {
                bail!("conflict");
            }
            Ok(self.server.store(lease))
        }
    }

    struct Replica {
        stop: CancellationToken,
        leading: Arc<AtomicBool>,
        task: tokio::task::JoinHandle<()>,
    }

    struct Working(Arc<AtomicI32>, Arc<AtomicBool>);

    impl Drop for Working {
        fn drop(&mut self) {
            self.0.fetch_sub(1, SeqCst);
            self.1.store(false, SeqCst);
        }
    }

    fn start(link: &Link, id: &str, working: &Arc<AtomicI32>) -> Replica {
        let (stop, leading) = (CancellationToken::new(), Arc::new(AtomicBool::new(false)));
        let mut elector = Elector::new(link.clone(), id, TIMING);
        let task = {
            let (stop, leading, working) = (stop.clone(), leading.clone(), working.clone());
            tokio::task::spawn_local(async move {
                let work = async || {
                    assert_eq!(working.fetch_add(1, SeqCst), 0, "overlapping leaders");
                    leading.store(true, SeqCst);
                    let _working = Working(working.clone(), leading.clone());
                    stop.cancelled().await;
                };
                elector.run(&stop, work).await;
            })
        };
        Replica {
            stop,
            leading,
            task,
        }
    }

    async fn until(replica: &Replica) -> Duration {
        let started = Instant::now();
        while !replica.leading.load(SeqCst) {
            assert!(started.elapsed() < Duration::from_secs(60));
            sleep(Duration::from_millis(50)).await;
        }
        started.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn one_leader_at_a_time_and_prompt_handover() {
        let scenario = async {
            let (server, working) = (Arc::new(Server::default()), Arc::default());
            let first = start(&server.link(), "pod-1", &working);
            until(&first).await;
            let second = start(&server.link(), "pod-2", &working);
            sleep(Duration::from_secs(60)).await;
            assert!(first.leading.load(SeqCst) && !second.leading.load(SeqCst));
            first.stop.cancel();
            first.task.await.unwrap();
            assert_eq!(server.holder(), "");
            assert!(until(&second).await < Duration::from_secs(5));
            let lease = server.lease.lock().unwrap().clone().unwrap();
            assert_eq!(lease["metadata"]["labels"]["keep"], "me");
            assert_eq!(lease["spec"]["leaseTransitions"], 1);
            assert_eq!(lease["spec"]["leaseDurationSeconds"], 15);
            second.stop.cancel();
            second.task.await.unwrap();
        };
        LocalSet::new().run_until(scenario).await;
    }

    #[tokio::test(start_paused = true)]
    async fn partitioned_leader_stops_before_the_next_starts() {
        let scenario = async {
            let (server, working) = (Arc::new(Server::default()), Arc::default());
            let link = server.link();
            let first = start(&link, "pod-1", &working);
            until(&first).await;
            let second = start(&server.link(), "pod-2", &working);
            sleep(Duration::from_secs(10)).await;
            link.down.store(true, SeqCst);
            let lost = Instant::now();
            while first.leading.load(SeqCst) {
                sleep(Duration::from_millis(50)).await;
            }
            assert!(lost.elapsed() <= Duration::from_millis(10_100));
            until(&second).await;
            assert!(lost.elapsed() <= Duration::from_secs(20));
            link.down.store(false, SeqCst);
            sleep(Duration::from_secs(60)).await;
            assert!(second.leading.load(SeqCst) && !first.leading.load(SeqCst));
            for replica in [first, second] {
                replica.stop.cancel();
                replica.task.await.unwrap();
            }
        };
        LocalSet::new().run_until(scenario).await;
    }

    #[tokio::test(start_paused = true)]
    async fn leader_stops_when_another_holds_the_lease() {
        let scenario = async {
            let (server, working) = (Arc::new(Server::default()), Arc::default());
            let first = start(&server.link(), "pod-1", &working);
            until(&first).await;
            let mut lease = server.lease.lock().unwrap().clone().unwrap();
            lease["spec"]["holderIdentity"] = json!("pod-go");
            server.store(lease);
            sleep(Duration::from_secs(3)).await;
            assert!(!first.leading.load(SeqCst));
            assert_eq!(server.holder(), "pod-go");
            first.stop.cancel();
            first.task.await.unwrap();
        };
        LocalSet::new().run_until(scenario).await;
    }
}
