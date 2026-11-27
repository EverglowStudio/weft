use super::{Result, require};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    future::Future,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Serialize)]
pub struct Phase {
    name: String,
    start_offset_ms: f64,
    end_offset_ms: f64,
    start_unix_us: u64,
    end_unix_us: u64,
    elapsed_ms: f64,
    success: bool,
}

pub struct Report {
    origin: Instant,
    origin_unix_us: u64,
    phases: Vec<Phase>,
}

fn unix_us() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_micros()
        .try_into()?)
}

impl Report {
    pub fn new() -> Result<Self> {
        Ok(Self {
            origin: Instant::now(),
            origin_unix_us: unix_us()?,
            phases: Vec::new(),
        })
    }

    pub async fn time<T>(
        &mut self,
        name: impl Into<String>,
        operation: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let name = name.into();
        require(
            !self.phases.iter().any(|phase| phase.name == name),
            "duplicate phase",
        )?;
        // Printing is outside the operation timer. Unix anchors are observations,
        // not a claim that wall time is monotonic or has microsecond precision.
        eprintln!(
            "{}",
            json!({"event": "item_body_phase_start", "phase": name, "pid": std::process::id(), "unix_us": unix_us()?, "offset_ms": self.origin.elapsed().as_secs_f64() * 1000.0})
        );
        let start_unix_us = unix_us()?;
        let start = Instant::now();
        let result = operation.await;
        let end = Instant::now();
        let phase = Phase {
            name: name.clone(),
            start_offset_ms: start.duration_since(self.origin).as_secs_f64() * 1000.0,
            end_offset_ms: end.duration_since(self.origin).as_secs_f64() * 1000.0,
            start_unix_us,
            end_unix_us: unix_us()?,
            elapsed_ms: end.duration_since(start).as_secs_f64() * 1000.0,
            success: result.is_ok(),
        };
        eprintln!(
            "{}",
            json!({"event": "item_body_phase_end", "pid": std::process::id(), "phase": phase})
        );
        self.phases.push(phase);
        result.map_err(|error| std::io::Error::other(format!("{name}: {error}")).into())
    }

    pub fn finish(self) -> Result<Value> {
        require(
            self.phases
                .iter()
                .all(|p| p.success && p.elapsed_ms.is_finite() && p.elapsed_ms >= 0.0),
            "invalid phase result",
        )?;
        let times: BTreeMap<_, _> = self
            .phases
            .iter()
            .map(|p| (p.name.clone(), p.elapsed_ms))
            .collect();
        Ok(
            json!({"origin_unix_us": self.origin_unix_us, "elapsed_ms": self.origin.elapsed().as_secs_f64() * 1000.0, "phases_ms": times, "phase_timestamps": self.phases}),
        )
    }
}
