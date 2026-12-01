//! Parallel Trip Booking Example — embedded Rust equivalent of
//! `sdks/typescript/examples/parallel-booking/index.ts`.
//!
//! Books flight + hotel + car concurrently; each leg is an independently
//! checkpointed step, and a single confirmation runs after all three.
//!
//! Run:
//!   cargo run -p embedded-examples --bin parallel-booking

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::trip::BookTrip;
use runstone::Registry;

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(BookTrip);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — book_trip registered\n");

    println!("→ Booking complete trip (flight + hotel + car)...");
    let run_id = orch
        .trigger(
            "book_trip",
            serde_json::json!({
                "flight_id": "AA123",
                "hotel_id": "MARRIOTT_SFO",
                "car_id": "HERTZ_COMPACT",
            }),
        )
        .await
        .unwrap();
    println!("  Run ID: {run_id}\n");

    println!("→ Waiting for all bookings to complete...");
    let out = util::wait_for_output(&orch, run_id, Duration::from_secs(30)).await;
    println!("✓ Trip booked successfully!\n");

    let (f, h, c) = (&out["flight"], &out["hotel"], &out["car"]);
    println!("→ Booking details:");
    println!(
        "  Flight:  {} (${})",
        f["booking_id"].as_str().unwrap(),
        f["price"]
    );
    println!(
        "  Hotel:   {} (${})",
        h["booking_id"].as_str().unwrap(),
        h["price"]
    );
    println!(
        "  Car:     {} (${})",
        c["booking_id"].as_str().unwrap(),
        c["price"]
    );

    let total =
        f["price"].as_f64().unwrap() + h["price"].as_f64().unwrap() + c["price"].as_f64().unwrap();
    println!("  Total:   ${total}");

    println!(
        "\n  Confirmation: {}",
        out["confirmation"]["confirmation_id"].as_str().unwrap()
    );
    println!(
        "  Sent to: {}",
        out["confirmation"]["sent_to"].as_str().unwrap()
    );

    let history = orch.history(run_id).await.unwrap();
    println!("\n→ Step execution order:");
    util::print_history_timed(&history);
    println!("\n  ℹ️  The first 3 steps ran in parallel");
    println!("     The confirmation step waited for all 3 to complete");

    println!("\n✓ done");
}
