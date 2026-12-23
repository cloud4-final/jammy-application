use anyhow::Result;
use jammy_common::obs::Metrics;
use prometheus::{Gauge, HistogramVec, IntCounterVec, IntGauge};

#[derive(Clone)]
pub struct Instruments {
    pub commands: IntCounterVec,
    pub duration: HistogramVec,
    pub transitions: IntCounterVec,
    pub cycle_errors: IntCounterVec,
    pub verdicts: IntCounterVec,
    pub is_leader: IntGauge,
    pub lease_active: IntGauge,
    pub pending: IntGauge,
    pub oldest: Gauge,
}

impl Instruments {
    pub fn new(metrics: &Metrics) -> Result<Self> {
        let verdicts = metrics.counter(
            "jammy_dispatcher_compliance_total",
            "Compliance verdicts recorded.",
            &["result"],
        )?;
        for result in ["met", "not_met", "no_data"] {
            verdicts.with_label_values(&[result]);
        }
        Ok(Self {
            commands: metrics.counter(
                "jammy_dispatcher_commands_total",
                "Plant commands sent by result.",
                &["result", "reason"],
            )?,
            duration: metrics.duration(
                "jammy_dispatcher_dispatch_duration_seconds",
                "Duration of one instruction dispatch.",
                &[],
            )?,
            transitions: metrics.counter(
                "jammy_dispatcher_leader_transitions_total",
                "Leader and lease state changes by kind.",
                &["kind"],
            )?,
            cycle_errors: metrics.counter(
                "jammy_dispatcher_cycle_errors_total",
                "Failed dispatch cycles by stage.",
                &["stage"],
            )?,
            verdicts,
            is_leader: metrics.gauge(
                "jammy_dispatcher_is_leader",
                "1 while this process holds the leader lock.",
            )?,
            lease_active: metrics.gauge(
                "jammy_dispatcher_lease_active",
                "1 while this process leads under an active site lease.",
            )?,
            pending: metrics.gauge(
                "jammy_dispatcher_pending_instructions",
                "Due and unexpired instructions waiting on the active leader.",
            )?,
            oldest: metrics.float_gauge(
                "jammy_dispatcher_oldest_pending_seconds",
                "Age of the oldest waiting instruction, 0 when none waits.",
            )?,
        })
    }

    pub fn transition(&self, kind: &str) {
        self.transitions.with_label_values(&[kind]).inc();
    }
}
