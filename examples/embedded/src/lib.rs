//! Embedded (in-process) Rust examples — the equivalent of
//! `sdks/typescript/examples/*` but driving the engine directly, no HTTP.
//!
//! Each binary under `src/bin/` mirrors one TypeScript example:
//!
//! | Binary               | TypeScript counterpart                  |
//! |----------------------|-----------------------------------------|
//! | `basic-invoice`      | `examples/basic-invoice/index.ts`       |
//! | `flight-booking`     | `examples/flight-booking/index.ts`      |
//! | `parallel-booking`   | `examples/parallel-booking/index.ts`    |
//! | `event-driven`       | `examples/event-driven/index.ts`        |
//! | `failure-handler`    | `examples/failure-handler/index.ts`     |
//! | `scheduled-reminder` | `examples/scheduled-reminder/index.ts`  |
//! | `realtime-progress`  | `examples/realtime-progress/index.ts`   |
//! | `csv-import`         | `examples/csv-import/index.ts`          |
//! | `drip-campaign`      | `examples/drip-campaign/index.ts`       |
//! | `ai-eval`            | `examples/ai-eval/index.ts`             |
//! | `step-fetch`         | `examples/step-fetch/index.ts`          |
//! | `full-demo`          | `examples/full-demo/index.ts`           |
//!
//! Run any of them:
//!
//! ```bash
//! cargo run -p embedded-examples --bin basic-invoice
//! ```

pub mod util;
pub mod workflows;
