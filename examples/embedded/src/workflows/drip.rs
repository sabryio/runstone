//! Equivalent of `drip-campaign/signup-drip.workflow.ts` — event-driven drip
//! emails with conditional logic: wait up to N days for engagement, branch on
//! the outcome, then check the user's plan before a final offer.
//!
//! Demo durations are scaled: one "day" is 2 seconds (the TS demo scales the
//! same way). Swap `DAY` for `Duration::from_secs(24 * 60 * 60)` in production.

use std::time::Duration;

use futures::future::BoxFuture;
use runstone::{Context, Workflow, WorkflowError};
use serde::{Deserialize, Serialize};

pub const DAY: Duration = Duration::from_secs(2);

// ── Events ─────────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct EmailClickedEvent {
    pub email_id: String,
    /// Correlation key — the campaign waits with this exact value.
    pub user_email: String,
    pub link_url: String,
}

impl runstone::Event for EmailClickedEvent {
    const NAME: &'static str = "resend/email.clicked";
}

// ── Mocks ──────────────────────────────────────────────────────────────────

fn send_email(to: &str, subject: &str) -> String {
    println!("[EMAIL] To: {to}, Subject: {subject}");
    format!(
        "email_{}_{}",
        crate::util::now_millis(),
        crate::util::rand_suffix(9)
    )
}

fn lookup_plan(email: &str) -> &'static str {
    let _ = email;
    "free"
}

// ── Workflow ───────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct DripUser {
    pub email: String,
    pub first_name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SignupDripInput {
    pub user: DripUser,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DripOutput {
    pub welcome_email_id: String,
    pub sent_power_tips: bool,
    pub sent_trial_offer: bool,
}

pub struct SignupDripCampaign;

impl Workflow for SignupDripCampaign {
    const NAME: &'static str = "signup_drip_campaign";
    type Input = SignupDripInput;
    type Output = DripOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            let email = input.user.email.clone();

            // 1. Welcome email.
            let welcome_id: String = ctx
                .step("send-welcome-email", || async {
                    Ok(send_email(
                        &email,
                        &format!("Welcome, {}!", input.user.first_name),
                    ))
                })
                .await?;

            // 2. Wait up to 3 "days" for a click, correlated by user email.
            //    Timeout is NOT fatal here — it just means "not engaged".
            let clicked = match ctx
                .wait_for_event::<EmailClickedEvent>(Some(&email), DAY * 3)
                .await
            {
                Ok(click) => {
                    ctx.log(&format!("user clicked {}", click.link_url));
                    true
                }
                Err(_) => {
                    ctx.log("no click within window — skipping power tips");
                    false
                }
            };

            let mut sent_power_tips = false;
            if clicked {
                // 3a. Engaged: wait a day, send power tips, wait another day.
                ctx.sleep("wait-1-day", DAY).await?;
                ctx.step("send-power-tips", || async {
                    Ok(send_email(&email, "5 power tips for your first week"))
                })
                .await?;
                sent_power_tips = true;
                ctx.sleep("wait-another-day", DAY).await?;
            }

            // 4. Check the plan; 5. trial offer if still free.
            let plan: String = ctx
                .step("lookup-plan", || async {
                    Ok(lookup_plan(&email).to_string())
                })
                .await?;
            let mut sent_trial_offer = false;
            if plan != "pro" {
                ctx.step("send-trial-offer", || async {
                    Ok(send_email(&email, "Upgrade to Pro — 20% off"))
                })
                .await?;
                sent_trial_offer = true;
            }

            Ok(DripOutput {
                welcome_email_id: welcome_id,
                sent_power_tips,
                sent_trial_offer,
            })
        })
    }
}
