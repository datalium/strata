namespace Datalium.Strata.Validation;

/// <summary>
/// Compile-time graph validation (STRATA-SPEC-004). Mirrors
/// <c>rust/strata-core/src/validate.rs</c> — same structural error
/// classes, same <c>STRATA_ERR_*</c> codes.
/// </summary>
public enum ValidationErrorKind
{
    MissingEntryPoint,
    OrphanNode,
    UnguardedCycle,
    DanglingEdge,

    /// <summary>A parallel group with no branches (<c>design/22-Graph-Structure-In-Definitions.md</c>).</summary>
    EmptyGroup,

    /// <summary>Two branches of one parallel group share a name.</summary>
    DuplicateBranch,

    /// <summary>
    /// A parallel group's quorum join is missing its count, or it is below 1 or above the branch count
    /// (<c>design/26-Parallel-Group-Controls-And-Joins.md</c>); or a map's is missing or below 1
    /// (<c>design/27-Map-Fan-Out.md</c>).
    /// </summary>
    InvalidQuorum,

    /// <summary>
    /// A wait node inside a map's template, at any depth (<c>design/29-Event-Waits-And-Timers.md</c>): a map
    /// item can't freeze.
    /// </summary>
    WaitInMap,

    /// <summary>
    /// An interrupt boundary inside a map's template, at any depth (<c>design/48-Boundaries-In-Definitions.md</c>):
    /// a map item can't freeze.
    /// </summary>
    BoundaryInMap,

    /// <summary>
    /// A node reachable from the entry point with no path to a node that ends the run
    /// (<c>design/Arch-Specs/STRATA-SPEC-004.md</c>): every path from it loops back.
    /// </summary>
    NoTerminal,

    // A new kind goes last. Each member's number is compiled into the code that uses it, so inserting one
    // renumbers those after it, a binary break that package validation reports (CP0011).

    /// <summary>
    /// A node's or a branch's name is blank (empty or only whitespace), or contains <c>/</c>, which separates
    /// the names in a node's path and its idempotency key (<c>design/22-Graph-Structure-In-Definitions.md</c>,
    /// <c>design/Arch-Specs/STRATA-SPEC-005.md</c>, section 10.2).
    /// </summary>
    InvalidName,
}

public sealed record ValidationError(
    ValidationErrorKind Kind,
    string Code,
    string Node,
    string? RelatedNode,
    string Message);
