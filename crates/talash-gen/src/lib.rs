//! Synthetic agent-trace workload and a brute-force oracle.
//!
//! PUBLIC API CONTRACT (other crates compile against these signatures; keep them):
//!
//! ```ignore
//! pub struct GenConfig { pub threads: usize, pub seed: u64, pub span_micros: u64,
//!                        pub customers: usize, pub p_crash: f64, pub p_late: f64 }
//! impl Default for GenConfig   // threads 1000, seed 7, one day, 2000 customers, 0.004, 0.003
//! pub struct GenInfo { pub projects: Vec<String>, pub models: Vec<String>, pub tags: Vec<String>,
//!                      pub vocab: Vec<String>, pub needles: Vec<String> }
//! pub fn generate(cfg: &GenConfig) -> (Vec<Event>, GenInfo);   // events sorted by ts (stable)
//! pub struct Oracle;            // impl Default + TraceEngine, answers by brute force
//! ```

mod generator;
mod oracle;

pub use generator::{generate, GenConfig, GenInfo, ENVS, ENV_WEIGHTS, EPOCH_MICROS, PROJECT_WEIGHTS};
pub use oracle::Oracle;

#[cfg(test)]
mod tests;
