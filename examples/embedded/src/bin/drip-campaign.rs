//! Drip Campaign Demo — embedded Rust equivalent of
//! `sdks/typescript/examples/drip-campaign/index.ts`.
//!
//! Event-driven drip emails with conditional logic: wait for engagement with a
//! timeout, branch on it, then check the plan. One "day" is 2 seconds here.
//!
//! Run:
//!   cargo run -p embedded-examples --bin drip-campaign

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::drip::{DripOutput, EmailClickedEvent, SignupDripCampaign, DAY};
use runstone::{Event, Registry};

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(SignupDripCampaign);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — signup_drip_campaign registered\n");
    println!("  (demo time scale: 1 day = {:?})\n", DAY);

    // ── Scenario 1: engaged user (clicks email) ───────────────────────────
    println!("═══ Scenario 1: Engaged User (clicks email) ═══\n");

    let run1 = orch
        .trigger(
            "signup_drip_campaign",
            serde_json::json!({
                "user": { "email": "engaged@example.com", "first_name": "Alice" },
            }),
        )
        .await
        .unwrap();
    println!("→ Triggered drip campaign: {run1}");

    // Simulate the user clicking the welcome email after "1 day".
    // Production: an email-service webhook POSTs to /publish/…; here we publish.
    let orch2 = orch.clone();
    tokio::spawn(async move {
        tokio::time::sleep(DAY).await;
        println!("\n→ [SIMULATED] User clicked email after 1 day");
        let _ = orch2
            .publish_correlated(
                EmailClickedEvent::NAME,
                Some("engaged@example.com"), // correlation: scoped to THIS campaign
                serde_json::to_value(EmailClickedEvent {
                    email_id: "welcome-0".into(),
                    user_email: "engaged@example.com".into(),
                    link_url: "https://acme.com/dashboard".into(),
                })
                .unwrap(),
            )
            .await;
    });

    println!("→ Waiting for campaign to complete...\n");
    let out = util::wait_for_output(&orch, run1, Duration::from_secs(30)).await;
    let result: DripOutput = serde_json::from_value(out).unwrap();
    println!("\n✓ Campaign completed:");
    println!("  Welcome email: {}", result.welcome_email_id);
    println!("  Sent power tips: {}", result.sent_power_tips);
    println!("  Sent trial offer: {}", result.sent_trial_offer);

    // ── Scenario 2: unengaged user ────────────────────────────────────────
    println!("\n\n═══ Scenario 2: Unengaged User (no click) ═══\n");
    let run2 = orch
        .trigger(
            "signup_drip_campaign",
            serde_json::json!({
                "user": { "email": "unengaged@example.com", "first_name": "Bob" },
            }),
        )
        .await
        .unwrap();
    println!("→ Triggered drip campaign: {run2}");
    println!("→ No click will occur — workflow waits 3 'days', skips power tips,\n  and sends the trial offer\n");

    let out = util::wait_for_output(&orch, run2, Duration::from_secs(30)).await;
    let result: DripOutput = serde_json::from_value(out).unwrap();
    println!("✓ Campaign completed:");
    println!("  Welcome email: {}", result.welcome_email_id);
    println!("  Sent power tips: {}", result.sent_power_tips);
    println!("  Sent trial offer: {}", result.sent_trial_offer);

    // ── Pattern comparison ────────────────────────────────────────────────
    println!("\n═══ Pattern Comparison ═══\n");
    println!("Inngest                          Workflow Engine");
    println!("─────────────────────────────    ────────────────────────────────");
    println!("ctx.waitForEvent(event,          ctx.wait_for_event::<EmailClickedEvent>(");
    println!("  correlationId, timeoutMs)        Some(&email), 3 * DAY)");
    println!("step.sleep(\"delay\", \"1 day\")     ctx.sleep(\"delay\", DAY)");
    println!(
        "if (clickEvent) {{ … }}           match wait_for_event {{ Ok(_) => …, Err(_) => … }}"
    );

    println!("\n✓ done");
}
