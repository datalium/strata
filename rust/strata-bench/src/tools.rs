//! The tools the tool-dispatch benchmarks call (`design/37-Benchmarks.md`,
//! "Tool dispatch"): two shapes of `#[strata_tool]`, the same JSON arguments
//! for each, and a middleware that does nothing. The criterion group
//! (`benches/engine.rs`, `tool_dispatch`), the scenario test below and the
//! allocation test (`tests/allocations.rs`) share them. The .NET twin is
//! `dotnet/benchmarks/Datalium.Strata.Benchmarks/Tools.cs` — keep the two in
//! step: same tool names, same arguments, same answers.
//!
//! Both shapes are flat, because a .NET `[StrataTool]` takes scalars only
//! (STRATA002, `design/20-Tool-Dispatch-And-Registry.md`).
//!
//! The JSON is the same text in both engines. Its property names are the C#
//! parameters' (camelCase: `unitPrice`), since the .NET generator names each
//! property after its parameter; here `#[serde(rename_all = "camelCase")]`
//! reads them into snake_case fields.

use datalium_strata::prelude::*;
use datalium_strata::tools::{Next, ToolCall, ToolMiddleware};
use datalium_strata::{BoxFuture, StrataError};
use serde::Deserialize;

/// `add`'s arguments.
#[derive(Debug, Clone, PartialEq, Deserialize, StrataSchema)]
pub struct AddArgs {
    pub a: f64,
    pub b: f64,
}

/// Two numbers and their sum: the smallest tool there is.
#[strata_tool(name = "add", description = "Adds two numbers.")]
pub async fn add(args: AddArgs) -> Result<String, StrataError> {
    Ok((args.a + args.b).to_string())
}

/// `quote`'s arguments: six flat fields, one of them optional.
#[derive(Debug, Clone, PartialEq, Deserialize, StrataSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuoteArgs {
    pub customer: String,
    pub sku: String,
    pub quantity: u32,
    pub unit_price: f64,
    pub express: bool,
    pub note: Option<String>,
}

/// A line's price: the quantity times the unit price, and 15 for express.
#[strata_tool(name = "quote", description = "Prices an order line.")]
pub async fn quote(args: QuoteArgs) -> Result<String, StrataError> {
    let express = if args.express { 15.0 } else { 0.0 };
    Ok((f64::from(args.quantity) * args.unit_price + express).to_string())
}

/// `add`'s arguments as a model sends them.
pub const ADD_JSON: &str = r#"{"a":2.5,"b":4.25}"#;

/// `quote`'s arguments as a model sends them, every field present.
pub const QUOTE_JSON: &str = r#"{"customer":"ACME Corp","sku":"A-100","quantity":3,"unitPrice":12.5,"express":true,"note":"leave it at the back door"}"#;

/// The shapes, as the benchmarks and tests name them: the tool's name and its
/// arguments.
pub const SHAPES: [(&str, &str); 2] = [("add", ADD_JSON), ("quote", QUOTE_JSON)];

/// A middleware that only runs the rest of the chain: what the chain itself
/// costs.
pub struct PassThrough;

impl ToolMiddleware for PassThrough {
    fn invoke<'a>(
        &'a self,
        call: ToolCall,
        next: Next<'a>,
    ) -> BoxFuture<'a, Result<String, StrataError>> {
        next.run(call)
    }
}

/// A registry with both tools.
pub fn registry() -> ToolRegistry {
    let mut registry = ToolRegistry::new();
    registry.register(Box::new(AddTool));
    registry.register(Box::new(QuoteTool));
    registry
}

/// [`registry`] with [`PassThrough`] around every call.
pub fn registry_with_middleware() -> ToolRegistry {
    let mut registry = registry();
    registry.use_middleware(PassThrough);
    registry
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a direct call of the tool `name` returns for `json`'s arguments.
    async fn direct(name: &str, json: &str) -> String {
        match name {
            "add" => add(serde_json::from_str(json).unwrap()).await.unwrap(),
            "quote" => quote(serde_json::from_str(json).unwrap()).await.unwrap(),
            _ => unreachable!(),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_level_of_tool_dispatch_gives_the_direct_calls_answer() {
        let (plain, layered) = (registry(), registry_with_middleware());
        assert_eq!(direct("add", ADD_JSON).await, "6.75");
        assert_eq!(direct("quote", QUOTE_JSON).await, "52.5");
        let bound: QuoteArgs = serde_json::from_str(QUOTE_JSON).unwrap();
        assert_eq!(bound.unit_price, 12.5);
        assert_eq!(bound.note.as_deref(), Some("leave it at the back door"));

        for (name, json) in SHAPES {
            let expected = direct(name, json).await;
            let generated = match name {
                "add" => AddTool.execute(json).await,
                _ => QuoteTool.execute(json).await,
            };

            assert_eq!(generated.unwrap(), expected, "{name}: generated");
            assert_eq!(
                plain.dispatch(name, json).await.unwrap(),
                expected,
                "{name}: registry"
            );
            assert_eq!(
                layered.dispatch(name, json).await.unwrap(),
                expected,
                "{name}: registry_middleware"
            );
        }
    }
}
