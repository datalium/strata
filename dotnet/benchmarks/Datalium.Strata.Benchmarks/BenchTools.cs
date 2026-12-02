using System.Globalization;
using System.Text.Json;
using Datalium.Strata.Tools;

namespace Datalium.Strata.Benchmarks;

/// <summary>
/// The tools the tool-dispatch benchmarks call (<c>design/37-Benchmarks.md</c>, "Tool dispatch"): two shapes
/// of <c>[StrataTool]</c>, the same JSON arguments for each, and a middleware that does nothing. The
/// <see cref="ToolDispatch"/> benchmarks, the scenario test and the allocation test share them. Mirrors
/// <c>rust/strata-bench/src/tools.rs</c>: same tool names, same arguments, same answers. Keep the two in step.
/// </summary>
/// <remarks>
/// Both shapes are flat: a <c>[StrataTool]</c> takes scalars only (STRATA002). The JSON is the same text in
/// both engines. Its property names are these parameters' (camelCase: <c>unitPrice</c>), since the generator
/// names each property after its parameter; the Rust twin reads them with
/// <c>#[serde(rename_all = "camelCase")]</c>.
/// </remarks>
public sealed partial class BenchTools
{
    /// <summary><c>add</c>'s arguments as a model sends them.</summary>
    public const string AddJson = """{"a":2.5,"b":4.25}""";

    /// <summary><c>quote</c>'s arguments as a model sends them, every field present.</summary>
    public const string QuoteJson =
        """{"customer":"ACME Corp","sku":"A-100","quantity":3,"unitPrice":12.5,"express":true,"note":"leave it at the back door"}""";

    /// <summary>The options the generated dispatch reads arguments with, for the benchmark that binds alone.</summary>
    public static readonly JsonSerializerOptions ArgumentOptions = new()
    {
        RespectNullableAnnotations = true,
        RespectRequiredConstructorParameters = true,
    };

    /// <summary>The shapes, as the benchmarks and tests name them: the tool's name and its arguments.</summary>
    public static readonly (string Name, string Json)[] Shapes = [("add", AddJson), ("quote", QuoteJson)];

    /// <summary>Two numbers and their sum: the smallest tool there is.</summary>
    [StrataTool(Name = "add", Description = "Adds two numbers.")]
    public static Task<string> AddAsync(double a, double b) =>
        Task.FromResult((a + b).ToString(CultureInfo.InvariantCulture));

    /// <summary>A line's price: the quantity times the unit price, and 15 for express.</summary>
    [StrataTool(Name = "quote", Description = "Prices an order line.")]
    public static Task<string> QuoteAsync(
        string customer, string sku, int quantity, double unitPrice, bool express, string? note = null) =>
        Task.FromResult((quantity * unitPrice + (express ? 15.0 : 0.0)).ToString(CultureInfo.InvariantCulture));

    /// <summary>A registry with both tools.</summary>
    public static ToolRegistry Registry() => new ToolRegistry().Register(new BenchTools());

    /// <summary><see cref="Registry"/> with <see cref="PassThrough"/> around every call.</summary>
    public static ToolRegistry RegistryWithMiddleware() => Registry().Use(new PassThrough());
}

/// <summary>
/// A twin of the arguments record the generator makes for <c>add</c>, which is private: what the benchmark
/// that binds alone reads.
/// </summary>
public sealed record AddArguments(double a, double b);

/// <summary>A twin of the arguments record the generator makes for <c>quote</c>.</summary>
public sealed record QuoteArguments(
    string customer, string sku, int quantity, double unitPrice, bool express, string? note = null);

/// <summary>A middleware that only runs the rest of the chain: what the chain itself costs.</summary>
public sealed class PassThrough : IToolMiddleware
{
    public Task<string> InvokeAsync(ToolCall call, ToolCallDelegate next, CancellationToken cancellationToken) =>
        next(call, cancellationToken);
}
