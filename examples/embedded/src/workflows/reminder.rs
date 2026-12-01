//! Equivalent of `scheduled-reminder/send-reminder.workflow.ts`.

use futures::future::BoxFuture;
use runstone::{Context, Workflow, WorkflowError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct ReminderUser {
    pub email: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SendReminderInput {
    pub user: ReminderUser,
    pub message: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EmailResult {
    pub id: String,
    pub status: String,
}

fn send_email(to: &str, subject: &str, body: &str) -> EmailResult {
    println!("[EMAIL] To: {to}");
    println!("[EMAIL] Subject: {subject}");
    println!("[EMAIL] Body: {body}");
    EmailResult {
        id: format!(
            "email_{}_{}",
            crate::util::now_millis(),
            crate::util::rand_suffix(9)
        ),
        status: "sent".into(),
    }
}

pub struct SendReminder;

impl Workflow for SendReminder {
    const NAME: &'static str = "send_reminder";
    type Input = SendReminderInput;
    type Output = EmailResult;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // TS also supports an absolute `sendAt` via ctx.sleepUntil; the
            // embedded equivalent is computing a Duration and ctx.sleep-ing.
            ctx.log(&format!("sending reminder to {}", input.user.email));

            let email = input.user.email.clone();
            let message = input.message.clone();
            let result: EmailResult = ctx
                .step("send-email", move || async move {
                    Ok(send_email(
                        &email,
                        "Reminder for your upcoming event",
                        &message,
                    ))
                })
                .await?;

            ctx.log(&format!("reminder sent: {}", result.id));
            Ok(result)
        })
    }
}
