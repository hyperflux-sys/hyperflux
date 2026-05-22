pub mod driver;

pub use driver::{
    DriverConfig, LatencyRecord, RunSummary, run_closed_loop, run_closed_loop_with_records,
};
