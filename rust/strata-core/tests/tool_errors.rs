//! What `#[strata_tool]` makes of a tool function's error, and that its
//! generated code names nothing it doesn't spell out
//! (`design/20-Tool-Dispatch-And-Registry.md`, "Errors";
//! `design/52-API-Review-1.0.md`, S6).

use datalium_strata::prelude::*;
use serde::Deserialize;

#[derive(Deserialize, StrataSchema)]
pub struct RefundArgs {
    pub amount: u32,
}

/// A module that redefines what the prelude would give the generated code:
/// its own `Result`, `Ok`, `Err`, `Box`, `String`, `Vec`, `Option`, `drop`,
/// `Send`, `Default` and `ToString`. A tool still compiles in it.
mod shadowed {
    #![allow(dead_code, non_snake_case, non_camel_case_types)]

    use datalium_strata::prelude::*;

    use super::RefundArgs;

    #[derive(Debug)]
    pub struct LedgerError(pub std::string::String);

    impl std::fmt::Display for LedgerError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "the ledger refused: {}", self.0)
        }
    }

    type Result<T> = std::result::Result<T, LedgerError>;

    struct Box;
    struct String;
    struct Vec;
    struct Option;
    fn Ok() {}
    fn Err() {}
    fn drop() {}
    trait Send {}
    trait Default {}
    trait ToString {}

    #[strata_tool(name = "refund", description = "Refunds part of an order.")]
    pub async fn refund(args: RefundArgs) -> Result<std::string::String> {
        if args.amount == 0 {
            return std::result::Result::Err(LedgerError("nothing to refund".into()));
        }
        std::result::Result::Ok(format!("refunded {}", args.amount))
    }

    #[strata_tool(
        name = "refund_with",
        description = "Refunds, with the call's context."
    )]
    pub async fn refund_with(
        args: RefundArgs,
        _ctx: ToolCallContext,
    ) -> Result<std::string::String> {
        std::result::Result::Ok(format!("refunded {}", args.amount))
    }
}

use shadowed::{RefundTool, RefundWithTool};

#[tokio::test]
async fn a_tool_compiles_and_runs_in_a_module_that_shadows_the_prelude() {
    assert_eq!(
        RefundTool.execute(r#"{"amount":5}"#).await.unwrap(),
        "refunded 5"
    );
    assert_eq!(
        RefundWithTool.execute(r#"{"amount":6}"#).await.unwrap(),
        "refunded 6"
    );
    assert!(matches!(
        RefundTool.execute(r#"{"amount":"x"}"#).await,
        Err(StrataError::ToolArgumentParseFailure(_))
    ));
}

#[tokio::test]
async fn an_error_that_is_display_reaches_the_caller_as_tool_call_failed_with_its_text() {
    let error = RefundTool.execute(r#"{"amount":0}"#).await.unwrap_err();
    match error {
        StrataError::ToolCallFailed {
            tool,
            message,
            transient,
            retry_after,
            ..
        } => {
            assert_eq!(tool, "refund");
            assert_eq!(message, "the ledger refused: nothing to refund");
            assert!(!transient);
            assert!(retry_after.is_none());
        }
        other => panic!("expected ToolCallFailed, got {other:?}"),
    }
}

#[strata_tool(name = "guarded", description = "Refuses large refunds.")]
async fn guarded(args: RefundArgs) -> Result<String, StrataError> {
    match args.amount {
        0 => Err(StrataError::ToolCallDenied {
            tool: "guarded".into(),
            reason: "over the limit".into(),
        }),
        1 => Err(StrataError::tool_call_failed_transient(
            "guarded",
            "the ledger is busy",
            Some(std::time::Duration::from_secs(2)),
        )),
        n => Ok(format!("refunded {n}")),
    }
}

#[tokio::test]
async fn a_strata_error_passes_through_unchanged() {
    assert!(matches!(
        GuardedTool.execute(r#"{"amount":0}"#).await,
        Err(StrataError::ToolCallDenied { tool, reason }) if tool == "guarded" && reason == "over the limit"
    ));
    assert!(matches!(
        GuardedTool.execute(r#"{"amount":1}"#).await,
        Err(StrataError::ToolCallFailed { transient: true, retry_after: Some(after), .. })
            if after == std::time::Duration::from_secs(2)
    ));
}

/// An error with no `Display`: there is nothing to tell the model but that
/// the tool failed.
#[derive(Debug)]
struct Opaque;

#[strata_tool(name = "opaque", description = "Fails without a message.")]
async fn opaque(_args: RefundArgs) -> Result<String, Opaque> {
    Err(Opaque)
}

#[strata_tool(name = "unit", description = "Fails with ().")]
async fn unit(_args: RefundArgs) -> Result<String, ()> {
    Err(())
}

#[tokio::test]
async fn any_other_error_is_tool_execution_failure() {
    assert!(matches!(
        OpaqueTool.execute(r#"{"amount":1}"#).await,
        Err(StrataError::ToolExecutionFailure(tool)) if tool == "opaque"
    ));
    assert!(matches!(
        UnitTool.execute(r#"{"amount":1}"#).await,
        Err(StrataError::ToolExecutionFailure(tool)) if tool == "unit"
    ));
}

#[tokio::test]
async fn a_string_or_a_boxed_error_is_display() {
    #[strata_tool(name = "texted", description = "Fails with a String.")]
    async fn texted(_args: RefundArgs) -> Result<String, String> {
        Err("out of stock".to_string())
    }
    #[strata_tool(name = "boxed", description = "Fails with a boxed error.")]
    async fn boxed(_args: RefundArgs) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Err("the warehouse is offline".into())
    }

    assert!(matches!(
        TextedTool.execute(r#"{"amount":1}"#).await,
        Err(StrataError::ToolCallFailed { message, .. }) if message == "out of stock"
    ));
    assert!(matches!(
        BoxedTool.execute(r#"{"amount":1}"#).await,
        Err(StrataError::ToolCallFailed { message, .. }) if message == "the warehouse is offline"
    ));
}
