using System.Text.Json;
using System.Text.Json.Serialization;
using Datalium.Strata.Memory;

namespace Datalium.Strata.Storage;

/// <summary>
/// The one mapping between <see cref="MessageRole"/> and its wire name, the lowercase name every history store
/// writes (<c>schema/history-record.schema.json</c>), as <c>strata-memory</c>'s <c>MessageRole::as_str</c> and
/// <c>parse</c>. Reads ignore case, so a role written as <c>"User"</c> (a .NET SQLite history store before
/// <c>1.0.0-rc.1</c>) still reads.
/// </summary>
internal static class HistoryRoles
{
    /// <summary>The wire name of <paramref name="role"/>.</summary>
    /// <exception cref="ArgumentOutOfRangeException">A role this build has no name for.</exception>
    public static string ToWire(MessageRole role) => role switch
    {
        MessageRole.System => "system",
        MessageRole.User => "user",
        MessageRole.Assistant => "assistant",
        MessageRole.Tool => "tool",
        _ => throw new ArgumentOutOfRangeException(nameof(role), role, "unknown message role"),
    };

    /// <summary>The role named <paramref name="role"/>, in any case.</summary>
    /// <exception cref="InvalidOperationException">A name this build doesn't know.</exception>
    public static MessageRole Parse(string role) =>
        Is(role, "system") ? MessageRole.System
        : Is(role, "user") ? MessageRole.User
        : Is(role, "assistant") ? MessageRole.Assistant
        : Is(role, "tool") ? MessageRole.Tool
        : throw new InvalidOperationException($"unknown role '{role}' in history store");

    private static bool Is(string role, string name) => string.Equals(role, name, StringComparison.OrdinalIgnoreCase);
}

/// <summary>Writes and reads a <see cref="MessageRole"/> in JSON by its wire name (<see cref="HistoryRoles"/>).</summary>
internal sealed class WireMessageRoleConverter : JsonConverter<MessageRole>
{
    public override MessageRole Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw new JsonException("a message role is a string");
        }

        try
        {
            return HistoryRoles.Parse(reader.GetString()!);
        }
        catch (InvalidOperationException e)
        {
            throw new JsonException(e.Message, e);
        }
    }

    public override void Write(Utf8JsonWriter writer, MessageRole value, JsonSerializerOptions options) =>
        writer.WriteStringValue(HistoryRoles.ToWire(value));
}
