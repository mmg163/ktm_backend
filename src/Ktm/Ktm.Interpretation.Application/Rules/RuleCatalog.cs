using System.Text.Json;

namespace Ktm.Interpretation.Application.Rules;

public sealed record CatalogLabel(string Id, string Label);

public sealed record RuleField(
    string Id,
    string Label,
    IReadOnlyList<string> TypeIds,
    string Unit,
    decimal Min,
    decimal Max,
    IReadOnlyList<string> Operators,
    string ConditionType,
    bool Implemented
);

public sealed record RuleSource(string Id, string Label, IReadOnlyList<RuleField> Fields);

public sealed record WeightRange(decimal Min, decimal Max);

public sealed record RuleActionOption(
    string Id,
    string Label,
    IReadOnlyList<string> TypeIds,
    WeightRange? WeightRange
);

public sealed record ProjectRule(string Code, string Name, string? ConditionType, bool Implemented);

public sealed record ConditionTypeDefinition(
    string Id,
    string TypeId,
    string SourceId,
    bool Implemented,
    IReadOnlyList<RuleField> Fields,
    JsonElement ParamsSchema
);

/// <summary>Метаданные редактора и допустимых типов условий.</summary>
public static class RuleCatalog
{
    private static readonly string[] ComparisonOperators = ["gt", "gte"];
    private static readonly RuleField Late = new(
        "lateMinutes",
        "Опоздание",
        ["presence"],
        "мин",
        0,
        240,
        ComparisonOperators,
        "late_arrival",
        true
    );
    private static readonly RuleField Absence = new(
        "absenceMinutes",
        "Отсутствие на рабочем месте",
        ["presence"],
        "мин",
        1,
        480,
        ComparisonOperators,
        "absence_on_workplace",
        true
    );
    private static readonly RuleField OverdueDays = new(
        "overdueDays",
        "Просрочка задачи",
        ["execution"],
        "дн",
        0,
        30,
        ComparisonOperators,
        "task_overdue",
        true
    );
    private static readonly RuleField OverdueMinutes = new(
        "overdueMinutes",
        "Просрочка задачи",
        ["execution"],
        "мин",
        0,
        43200,
        ComparisonOperators,
        "task_overdue",
        true
    );
    private static readonly RuleField Denied = new(
        "deniedCount",
        "Отказы в доступе",
        ["access"],
        "раз",
        0,
        20,
        ComparisonOperators,
        "access_denied_repeat",
        false
    );

    public static IReadOnlyList<CatalogLabel> Types { get; } =
    [new("presence", "Присутствие"), new("execution", "Исполнение задач"), new("access", "Доступ")];
    public static IReadOnlyList<CatalogLabel> Operators { get; } =
    [new("gt", "больше"), new("gte", "не меньше"), new("lt", "меньше"), new("lte", "не больше")];
    public static IReadOnlyList<CatalogLabel> Severities { get; } =
    [
        new("observation", "Наблюдение"),
        new("low", "Низкая"),
        new("medium", "Средняя"),
        new("high", "Высокая"),
        new("critical", "Критическая"),
    ];
    public static IReadOnlyList<RuleSource> Sources { get; } =
    [
        new("skud", "СКУД", [Late, Denied]),
        new("cv", "Видео", [Absence]),
        new("1c-do", "1С:ДО", [OverdueDays, OverdueMinutes]),
    ];
    public static IReadOnlyList<RuleActionOption> Actions { get; } =
    [
        new("score", "Изменить оценку", ["presence", "execution"], new(0, 100)),
        new("signal", "Создать сигнал", ["presence", "execution", "access"], null),
        new("incident", "Создать инцидент", ["access"], null),
    ];

    public static IReadOnlyList<ConditionTypeDefinition> ConditionTypes { get; } =
    [
        new(
            "late_arrival",
            "presence",
            "skud",
            true,
            [Late],
            Schema(
                """
                {"type":"object","additionalProperties":false,"properties":{"shift":{"type":"object","default":{"mode":"schedule"},"additionalProperties":false,"properties":{"mode":{"type":"string","enum":["schedule","fixed"]},"start":{"type":"string","pattern":"^([01][0-9]|2[0-3]):[0-5][0-9]$"}},"required":["mode"],"oneOf":[{"properties":{"mode":{"const":"schedule"}},"not":{"required":["start"]}},{"properties":{"mode":{"const":"fixed"}},"required":["start"]}]},"category":{"type":"string","enum":["A","B","auto"],"default":"auto"},"checkEarlyLeave":{"type":"boolean","const":false,"default":false}}}
                """
            )
        ),
        new(
            "absence_on_workplace",
            "presence",
            "cv",
            true,
            [Absence],
            Schema(
                """
                {"type":"object","additionalProperties":false,"properties":{"workHoursOnly":{"type":"boolean","default":true},"minGapToMergeMin":{"type":"integer","minimum":0,"default":2}}}
                """
            )
        ),
        new(
            "task_overdue",
            "execution",
            "1c-do",
            true,
            [OverdueDays, OverdueMinutes],
            Schema(
                """
                {"type":"object","additionalProperties":false,"properties":{"graceMin":{"type":"integer","minimum":0,"default":0}}}
                """
            )
        ),
        new(
            "access_denied_repeat",
            "access",
            "skud",
            false,
            [Denied],
            Schema(
                """
                {"type":"object","additionalProperties":false,"properties":{"windowHours":{"type":"integer","minimum":1,"default":24}}}
                """
            )
        ),
    ];

    public static IReadOnlyDictionary<string, JsonElement> ParamSchemas { get; } =
        ConditionTypes.ToDictionary(type => type.Id, type => type.ParamsSchema);

    public static IReadOnlyList<ProjectRule> ProjectRules { get; } =
    [
        new("ALL-03", "Незавершённая подзадача", "subtask_incomplete", false),
        new("ALL-06", "Отсутствие всю смену", "absence_whole_shift", false),
        new("ALL-07", "Запрещённая зона", "forbidden_zone", false),
        new("ALL-08", "Отсутствие СИЗ", "no_ppe", false),
        new("SRV", "Сервисное обслуживание", null, false),
        new("QLT", "Контроль качества", null, false),
        new("DSN", "Конструкторская работа", null, false),
        new("CNC", "Программирование ЧПУ", null, false),
        new("PRD", "Производство", null, false),
        new("CRT", "Сертификация", null, false),
        new("MGR", "Руководители", null, false),
    ];

    private static JsonElement Schema(string json) => JsonSerializer.Deserialize<JsonElement>(json);
}
