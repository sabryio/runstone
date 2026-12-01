//! Equivalent of `ai-eval/agent.workflow.ts` and `ai-eval/scorers.workflow.ts`
//! — an agent run scored by three separate scorer workflows, invoked via
//! `ctx.call` sequentially or in parallel.

use futures::future::BoxFuture;
use runstone::{Context, Workflow, WorkflowError};
use serde::{Deserialize, Serialize};

// ── Shared types ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCall {
    pub name: String,
    pub input: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Score {
    pub name: String,
    pub value: f64,
    #[serde(default)]
    pub reason: String,
}

fn call_llm_judge(rubric: &str) -> Score {
    let _ = rubric;
    // Mock judge — production would parse a real LLM response.
    let nanos = crate::util::now_millis() as f64;
    let score = 0.7 + ((nanos * 7.0) % 0.3);
    Score {
        name: String::new(),
        value: (score * 100.0).round() / 100.0,
        reason: "Mocked evaluation - replace with real LLM judge".into(),
    }
}

macro_rules! llm_scorer {
    ($ty:ident, $name:literal, $step:literal, $score_name:literal, $rubric:literal) => {
        pub struct $ty;

        impl Workflow for $ty {
            const NAME: &'static str = $name;
            type Input = PromptOutputPair;
            type Output = Score;

            fn run(
                &self,
                ctx: Context,
                input: Self::Input,
            ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
                Box::pin(async move {
                    let rubric =
                        format!($rubric, prompt = input.prompt, answer = input.actual_output);
                    let mut result: Score = ctx
                        .step($step, || async {
                            ctx.log(concat!("calling LLM judge for ", $score_name));
                            tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                            Ok(call_llm_judge(&rubric))
                        })
                        .await?;
                    result.name = $score_name.into();
                    Ok(result)
                })
            }
        }
    };
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PromptOutputPair {
    pub prompt: String,
    pub actual_output: String,
}

llm_scorer!(
    ScoreConciseness,
    "score_conciseness",
    "judge-conciseness",
    "conciseness",
    "Grade whether the answer is concise and free of filler.\n\nQuestion: {prompt}\nAnswer: {answer}\n\n1 = maximally concise while still complete, 0 = rambling."
);

llm_scorer!(
    ScoreHelpfulness,
    "score_helpfulness",
    "judge-helpfulness",
    "helpfulness",
    "Grade how well the answer addresses the user's request.\n\nQuestion: {prompt}\nAnswer: {answer}\n\n1 = fully answers it, 0 = ignores it."
);

/// Deterministic check: did the agent repeat identical tool calls?
pub struct ScoreToolEfficiency;

impl Workflow for ScoreToolEfficiency {
    const NAME: &'static str = "score_tool_efficiency";
    type Input = Vec<ToolCall>;
    type Output = Score;

    fn run(
        &self,
        ctx: Context,
        calls: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            let score: Score = ctx
                .step("check-duplicate-tool-calls", || async {
                    let mut seen = std::collections::HashSet::new();
                    let mut duplicates = 0usize;
                    for c in &calls {
                        let key = serde_json::to_string(c).unwrap_or_default();
                        if !seen.insert(key) {
                            duplicates += 1;
                        }
                    }
                    let value = if calls.is_empty() {
                        1.0
                    } else {
                        1.0 - (duplicates as f64 / calls.len() as f64)
                    };
                    let reason = format!("{duplicates} duplicate call(s) out of {}", calls.len());
                    Ok(Score {
                        name: "tool_efficiency".into(),
                        value: (value * 100.0).round() / 100.0,
                        reason,
                    })
                })
                .await?;
            Ok(score)
        })
    }
}

// ── The agent ──────────────────────────────────────────────────────────────

struct MockAgentReply {
    content: String,
    tool_calls: Vec<ToolCall>,
}

fn run_mock_agent(prompt: &str) -> MockAgentReply {
    MockAgentReply {
        content: format!(
            "Here's my response to \"{prompt}\". This is a moderately verbose answer \
that demonstrates the scoring system. The agent called several tools to research \
the topic and compile this response."
        ),
        tool_calls: vec![
            ToolCall {
                name: "search_database".into(),
                input: serde_json::json!({"query": "workflow engines"}),
            },
            ToolCall {
                name: "fetch_documentation".into(),
                input: serde_json::json!({"topic": "rust async"}),
            },
            ToolCall {
                name: "search_database".into(),
                input: serde_json::json!({"query": "workflow engines"}),
            }, // duplicate!
        ],
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AgentInput {
    pub prompt: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EvalOutput {
    pub content: String,
    pub scores: Scores,
    pub score_details: Vec<Score>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Scores {
    pub conciseness: f64,
    pub helpfulness: f64,
    pub tool_efficiency: f64,
}

async fn run_agent_step(
    ctx: &Context,
    prompt: String,
) -> Result<(String, Vec<ToolCall>), WorkflowError> {
    ctx.step("run-agent", move || async move {
        ctx.log(&format!("running agent with prompt: \"{prompt}\""));
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let reply = run_mock_agent(&prompt);
        Ok::<_, WorkflowError>((reply.content, reply.tool_calls))
    })
    .await
}

/// Sequential scoring — one `ctx.call` per scorer.
pub struct RunAgentWithEval;

impl Workflow for RunAgentWithEval {
    const NAME: &'static str = "run_agent_with_eval";
    type Input = AgentInput;
    type Output = EvalOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            let (content, tool_calls) = run_agent_step(&ctx, input.prompt.clone()).await?;

            let conciseness: Score = ctx
                .call(
                    "score_conciseness",
                    PromptOutputPair {
                        prompt: input.prompt.clone(),
                        actual_output: content.clone(),
                    },
                )
                .await?;
            let helpfulness: Score = ctx
                .call(
                    "score_helpfulness",
                    PromptOutputPair {
                        prompt: input.prompt.clone(),
                        actual_output: content.clone(),
                    },
                )
                .await?;
            let tool_efficiency: Score = ctx
                .call("score_tool_efficiency", tool_calls.clone())
                .await?;

            Ok(EvalOutput {
                scores: Scores {
                    conciseness: conciseness.value,
                    helpfulness: helpfulness.value,
                    tool_efficiency: tool_efficiency.value,
                },
                score_details: vec![conciseness, helpfulness, tool_efficiency],
                content,
            })
        })
    }
}

/// Parallel scoring — scorers run concurrently via `try_join3`.
pub struct RunAgentWithParallelEval;

impl Workflow for RunAgentWithParallelEval {
    const NAME: &'static str = "run_agent_with_parallel_eval";
    type Input = AgentInput;
    type Output = EvalOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            let (content, tool_calls) = run_agent_step(&ctx, input.prompt.clone()).await?;

            let p = input.prompt.clone();
            let c2 = content.clone();
            let (conciseness, helpfulness, tool_efficiency): (Score, Score, Score) = futures::try_join!(
                async {
                    ctx.call(
                        "score_conciseness",
                        PromptOutputPair {
                            prompt: p,
                            actual_output: c2,
                        },
                    )
                    .await
                },
                async {
                    ctx.call(
                        "score_helpfulness",
                        PromptOutputPair {
                            prompt: input.prompt.clone(),
                            actual_output: content.clone(),
                        },
                    )
                    .await
                },
                async { ctx.call("score_tool_efficiency", tool_calls.clone()).await }
            )?;

            Ok(EvalOutput {
                scores: Scores {
                    conciseness: conciseness.value,
                    helpfulness: helpfulness.value,
                    tool_efficiency: tool_efficiency.value,
                },
                score_details: vec![conciseness, helpfulness, tool_efficiency],
                content,
            })
        })
    }
}
