use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use workflow_engine::{Context, Workflow, WorkflowError};

#[derive(Debug, Serialize, Deserialize)]
pub struct OnboardUserInput {
    pub user_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Profile {
    pub id: String,
    pub user_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OnboardUserOutput {
    pub profile_id: String,
}

pub struct OnboardUser;

impl Workflow for OnboardUser {
    const NAME: &'static str = "onboard_user";
    type Input = OnboardUserInput;
    type Output = OnboardUserOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            let profile: Profile = ctx
                .step("create-profile", || async {
                    Ok(Profile {
                        id: format!("profile_{}", &input.user_id),
                        user_id: input.user_id.clone(),
                    })
                })
                .await?;

            ctx.step("send-welcome-email", || async {
                ctx.log(&format!("would send welcome email to {}", profile.user_id));
                Ok::<(), WorkflowError>(())
            })
            .await?;

            Ok(OnboardUserOutput {
                profile_id: profile.id,
            })
        })
    }
}
