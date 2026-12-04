using System.Text.Json;
using System.Text.Json.Serialization;

namespace Ktm.Api.Access;

/// <summary>Сотрудник, указанный в правиле или среди кандидатов.</summary>
public sealed record BindingEmployeeResponse(Guid EmployeeId, string FullName);
/// <summary>Правило сопоставления устройства с сотрудниками.</summary>
public sealed record BindingRuleResponse(Guid RuleId, string Name, string Source, string DeviceId, string? WorkplaceLabel,
    DateTime ValidFrom, DateTime? ValidTo, bool IsActive, IReadOnlyList<BindingEmployeeResponse> Employees, DateTime UpdatedAt);
/// <summary>Страница правил сопоставления.</summary>
public sealed record BindingRulePage(IReadOnlyList<BindingRuleResponse> Items, long Total, int Page, int PageSize);
/// <summary>Параметры нового правила.</summary>
public sealed record CreateBindingRuleRequest(string? Name, string? Source, string? DeviceId, string? WorkplaceLabel,
    [property: JsonConverter(typeof(BindingUtcTimestampConverter))] DateTimeOffset? ValidFrom,
    [property: JsonConverter(typeof(BindingUtcTimestampConverter))] DateTimeOffset? ValidTo, Guid[]? EmployeeIds);
/// <summary>Полная замена правила.</summary>
public sealed record ReplaceBindingRuleRequest(string? Name, string? Source, string? DeviceId, string? WorkplaceLabel,
    [property: JsonConverter(typeof(BindingUtcTimestampConverter))] DateTimeOffset? ValidFrom,
    [property: JsonConverter(typeof(BindingUtcTimestampConverter))] DateTimeOffset? ValidTo, Guid[]? EmployeeIds, bool? IsActive);
/// <summary>Запрос на уточнение идентификатора.</summary>
public sealed record ResolveBindingRequest(string? Source, string? ExternalPersonId, Guid? EmployeeId,
    [property: JsonConverter(typeof(BindingUtcTimestampConverter))] DateTimeOffset? ValidFrom);
/// <summary>Дата начала запрошенного пересмотра.</summary>
public sealed record ResolveBindingResponse(DateTime RebindFrom);
/// <summary>Группа событий, ожидающих уточнения.</summary>
public sealed record UnmatchedBindingGroup(string GroupKey, string Source, string? ExternalPersonId, string? DeviceId,
    string Status, string Reason, long EventsCount, DateTime FirstOccurredAt, DateTime LastOccurredAt,
    IReadOnlyList<BindingEmployeeResponse> Candidates);
/// <summary>Число текущих результатов за последние сутки.</summary>
public sealed record BindingSummary(long Bound, long Ambiguous, long Unmatched);
/// <summary>Страница групп уточнений и сводка.</summary>
public sealed record UnmatchedBindingPage(IReadOnlyList<UnmatchedBindingGroup> Items, long Total, int Page, int PageSize, BindingSummary Summary);

/// <summary>Проверяет временные отметки API Binding в UTC.</summary>
public sealed class BindingUtcTimestampConverter : JsonConverter<DateTimeOffset?>
{
    public override DateTimeOffset? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.Null) return null;
        if (reader.TokenType != JsonTokenType.String) throw new JsonException("A UTC timestamp is required.");
        var value = reader.GetString();
        if (value is null || !value.EndsWith('Z') || !DateTimeOffset.TryParse(value, out var timestamp) || timestamp.Offset != TimeSpan.Zero)
            throw new JsonException("A UTC timestamp ending in Z is required.");
        return timestamp;
    }

    public override void Write(Utf8JsonWriter writer, DateTimeOffset? value, JsonSerializerOptions options)
    {
        if (value is null) writer.WriteNullValue();
        else writer.WriteStringValue(value.Value.UtcDateTime);
    }
}
