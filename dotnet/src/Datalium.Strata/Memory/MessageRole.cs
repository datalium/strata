namespace Datalium.Strata.Memory;

/// <summary>
/// Who wrote a <see cref="ChatMessage"/> (design/03-Architecture.md). Every history store writes it by its
/// wire name, the member's name in lowercase (<c>"user"</c>), which <c>schema/history-record.schema.json</c>
/// names and <c>strata-memory</c>'s <c>MessageRole</c> writes too; the stores read it in any case.
/// </summary>
public enum MessageRole
{
    System,
    User,
    Assistant,
    Tool,
}
