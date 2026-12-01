//! Equivalent of `event-driven/chat-completion.workflow.ts` and
//! `event-driven/summarize-content.workflow.ts` — a shared rate-limited
//! workflow invoked via `ctx.call` (the analog of Inngest's `step.invoke`).

use futures::future::BoxFuture;
use runstone::{Context, Workflow, WorkflowError};
use serde::{Deserialize, Serialize};

// ── chat_completion — the shared, rate-limited GPT-4 workflow ──────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub role: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatChoice {
    pub index: u32,
    pub message: Message,
    pub finish_reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompletionOutput {
    pub id: String,
    pub object: String,
    pub created: u64,
    pub model: String,
    pub choices: Vec<ChatChoice>,
    pub usage: Usage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Usage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub total_tokens: u32,
}

fn call_openai(messages: &[Message]) -> CompletionOutput {
    let user = messages
        .iter()
        .find(|m| m.role == "user")
        .map(|m| m.content.as_str())
        .unwrap_or_default();
    let mock = if user.contains("Summarize") {
        "This content discusses various topics including product launches and customer engagement."
    } else {
        "Here is a summary of the content."
    };
    CompletionOutput {
        id: format!("chatcmpl-{}", crate::util::now_millis()),
        object: "chat.completion".into(),
        created: (crate::util::now_millis() / 1000) as u64,
        model: "gpt-4".into(),
        choices: vec![ChatChoice {
            index: 0,
            message: Message {
                role: "assistant".into(),
                content: mock.into(),
            },
            finish_reason: "stop".into(),
        }],
        usage: Usage {
            prompt_tokens: 50,
            completion_tokens: 20,
            total_tokens: 70,
        },
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ChatCompletionInput {
    pub messages: Vec<Message>,
}

pub struct ChatCompletion;

impl Workflow for ChatCompletion {
    const NAME: &'static str = "chat_completion";
    type Input = ChatCompletionInput;
    type Output = CompletionOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // Rate-limited GPT-4 call — all workflows share this bottleneck.
            let response: CompletionOutput = ctx
                .step("call-openai", || async {
                    ctx.log(&format!(
                        "calling OpenAI with {} messages",
                        input.messages.len()
                    ));
                    Ok(call_openai(&input.messages))
                })
                .await?;
            Ok(response)
        })
    }
}

// ── summarize_content — event-triggered pipeline that calls chat_completion ─

#[derive(Debug, Serialize, Deserialize)]
pub struct SummarizeContentInput {
    pub content_id: String,
    pub bucket: String,
    pub key: String,
    pub client_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SummarizeOutput {
    pub success: bool,
    pub summary_id: String,
}

/// The `ai/summarize.content` event (`defineEvent` equivalent): a typed name +
/// payload. Publishing it through the Orchestrator fans out to subscribed
/// workflows.
#[derive(Debug, Serialize, Deserialize)]
pub struct ContentSummarizeEvent {
    pub content_id: String,
    pub bucket: String,
    pub key: String,
    pub client_id: String,
}

impl runstone::Event for ContentSummarizeEvent {
    const NAME: &'static str = "ai/summarize.content";
}

struct VectorMatch {
    text: &'static str,
}

fn query_vector_db() -> Vec<VectorMatch> {
    vec![
        VectorMatch {
            text: "Product launch announcement scheduled for next quarter.",
        },
        VectorMatch {
            text: "Customer engagement metrics show 40% increase.",
        },
        VectorMatch {
            text: "New features include AI-powered recommendations.",
        },
    ]
}

const TRANSCRIPT: &str = "This is a transcript of our product launch event. \
We discussed the new AI features, customer feedback, and roadmap for Q2. \
The team demonstrated live demos and answered questions from attendees.";

pub struct SummarizeContent;

impl Workflow for SummarizeContent {
    const NAME: &'static str = "summarize_content";
    type Input = SummarizeContentInput;
    type Output = SummarizeOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // Step 1: vector DB lookup for relevant context.
            let matches: Vec<String> = ctx
                .step("query-vectordb", || async {
                    ctx.log(&format!(
                        "querying vector DB for content: {}",
                        input.content_id
                    ));
                    Ok(query_vector_db()
                        .into_iter()
                        .map(|m| m.text.to_string())
                        .collect())
                })
                .await?;

            // Step 2: read the transcript from S3.
            let transcript: String = ctx
                .step("read-s3-file", || async {
                    ctx.log(&format!(
                        "reading file: s3://{}/{}",
                        input.bucket, input.key
                    ));
                    Ok(TRANSCRIPT.to_string())
                })
                .await?;

            // Step 3: call the shared completion workflow (like step.invoke).
            let prompt = format!(
                "Question: Summarize my content: \n{transcript}. \nInformation: {}",
                matches.join(". ")
            );
            let completion: CompletionOutput = ctx
                .call(
                    "chat_completion",
                    ChatCompletionInput {
                        messages: vec![
                            Message { role: "system".into(), content: "You are a helpful assistant that summarizes content for product launches.".into() },
                            Message { role: "user".into(), content: prompt },
                        ],
                    },
                )
                .await?;
            let summary = completion
                .choices
                .first()
                .map(|c| c.message.content.clone())
                .unwrap_or_default();

            // Step 4: persist.
            let summary: String = ctx
                .step("save-to-db", || async {
                    ctx.log("saving summary to database");
                    Ok(format!(
                        "summary_{}_{}",
                        crate::util::now_millis(),
                        summary.len()
                    ))
                })
                .await?;

            // Step 5: notify the client.
            ctx.step("websocket-push-to-client", || async {
                ctx.log(&format!(
                    "pushing notification to client: {}",
                    input.client_id
                ));
                Ok(())
            })
            .await?;

            Ok(SummarizeOutput {
                success: true,
                summary_id: summary,
            })
        })
    }
}
