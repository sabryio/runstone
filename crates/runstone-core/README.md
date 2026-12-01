# runstone-core

The engine behind [Runstone](https://crates.io/crates/runstone): durable runs,
checkpointed steps, retries, events, and scheduling — with **no transport and
no I/O in the domain**.

Most applications depend on the [`runstone`](https://crates.io/crates/runstone)
umbrella crate. Depend on this one directly only when you are writing your own
transport adapter (gRPC, CLI, Kafka, Lambda…) or your own composition root.

## Clean Architecture

```
domain  ←  ports  ←  adapters
                  ←  application
```

Nothing points back inward: the domain knows nothing about storage, HTTP, or
even `tokio`.

| Layer | Module | May depend on |
|---|---|---|
| Domain | `src/domain` | nothing |
| Ports | `src/ports` | domain |
| Adapters | `src/adapters` | domain, ports |
| Application | `src/application` | all of the above |

| Module | Contents |
|---|---|
| `domain` | `Workflow`, `Context`, `Event`, `RunStatus`, `WorkflowError`, retry policy |
| `ports` | `StateStore`, `Clock`, `EventPublisher`, `EventSubscriber`, `RealtimeBus`, `WorkflowInvoker` |
| `adapters::memory` | `MemoryStateStore`, `MemoryEventBus`, `BroadcastRealtimeBus`, `RealClock`, `TestClock` |
| `application` | `Orchestrator`, `Registry`, `AdminClient`, `RemoteHub`, `RemoteWorkflow` |

The run lifecycle is a state machine with an allowed-transition table
enforced by every `StateStore` adapter (`RunStatus::can_transition_to`).

## Features

| Feature | Effect |
|---|---|
| `testing` | exposes the virtual-time harness: `test_client`, `TestEngine`, `TestClock` |

## Example

```rust
use runstone_core::{Context, Workflow, WorkflowError};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct MyInput { pub id: String }

#[derive(Debug, Serialize, Deserialize)]
pub struct MyOutput { pub result: String }

pub struct MyWorkflow;

impl Workflow for MyWorkflow {
    const NAME: &'static str = "my_workflow";
    type Input = MyInput;
    type Output = MyOutput;

    fn run(&self, ctx: Context, input: Self::Input)
        -> BoxFuture<'static, Result<Self::Output, WorkflowError>>
    {
        Box::pin(async move {
            let result = ctx.step("process", || async {
                Ok(format!("processed {}", input.id))
            }).await?;
            Ok(MyOutput { result })
        })
    }
}
```

## License

MIT OR Apache-2.0, at your option.
