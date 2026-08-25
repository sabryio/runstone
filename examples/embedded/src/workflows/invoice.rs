//! Equivalent of `basic-invoice/send-invoice.workflow.ts` and
//! `basic-invoice/process-refund.workflow.ts`.

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use workflow_engine::{Context, Workflow, WorkflowError};

#[derive(Debug, Serialize, Deserialize)]
pub struct SendInvoiceInput {
    pub customer: String,
    pub amount: f64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct InvoiceOutput {
    pub invoice_id: String,
    pub sent_to: String,
}

pub struct SendInvoice;

impl Workflow for SendInvoice {
    const NAME: &'static str = "send_invoice";
    type Input = SendInvoiceInput;
    type Output = InvoiceOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            ctx.log(&format!(
                "invoicing {} for {}",
                input.customer, input.amount
            ));
            let invoice_id: String = ctx
                .step("create-invoice", || async {
                    Ok(format!("inv_{}", crate::util::now_millis()))
                })
                .await?;
            ctx.step("send-email", || async {
                ctx.log(&format!(
                    "emailing invoice {invoice_id} to {}",
                    input.customer
                ));
                Ok(())
            })
            .await?;
            Ok(InvoiceOutput {
                invoice_id,
                sent_to: input.customer,
            })
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessRefundInput {
    pub invoice_id: String,
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RefundOutput {
    pub refund_id: String,
    pub status: String,
}

pub struct ProcessRefund;

impl Workflow for ProcessRefund {
    const NAME: &'static str = "process_refund";
    type Input = ProcessRefundInput;
    type Output = RefundOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            ctx.log(&format!(
                "processing refund for invoice {}: {}",
                input.invoice_id, input.reason
            ));
            let refund_id: String = ctx
                .step("issue-refund", || async {
                    Ok(format!("ref_{}", crate::util::now_millis()))
                })
                .await?;
            ctx.step("notify-customer", || async {
                ctx.log(&format!("customer notified of refund {refund_id}"));
                Ok(())
            })
            .await?;
            Ok(RefundOutput {
                refund_id,
                status: "issued".into(),
            })
        })
    }
}
