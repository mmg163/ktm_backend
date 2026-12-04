using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Ktm.Interpretation.Application.Rules;

public sealed class RuleValidator(IRuleDirectoryLookup directory)
{
    public async Task<RuleValidationResult> ValidateAsync(
        RuleDraft draft,
        CancellationToken cancellationToken
    )
    {
        var errors = new Dictionary<string, string[]>();
        var warnings = new List<RuleWarning>();
        void Error(string key, string message) => errors[key] = [message];

        if (string.IsNullOrWhiteSpace(draft.Name) || draft.Name.Length > 120)
            Error("name", "Укажите название от 1 до 120 символов.");
        if (!RuleCatalog.Types.Any(item => item.Id == draft.TypeId))
            Error("typeId", "Выберите тип правила.");
        if (!RuleCatalog.Sources.Any(item => item.Id == draft.SourceId))
            Error("sourceId", "Выберите источник данных.");

        var definition = RuleCatalog.ConditionTypes.FirstOrDefault(item =>
            item.Id == draft.ConditionType
        );
        var project = RuleCatalog.ProjectRules.FirstOrDefault(item =>
            item.ConditionType != null && item.ConditionType == draft.ConditionType
        );
        if (definition is null && project is null)
            Error("conditionType", "Выберите тип условия.");
        else if (definition is not null)
        {
            if (draft.TypeId != definition.TypeId)
                Error("typeId", "Тип не соответствует условию.");
            if (draft.SourceId != definition.SourceId)
                Error("sourceId", "Источник не соответствует условию.");
            var field = definition.Fields.FirstOrDefault(item =>
                item.Id == draft.Condition?.FieldId
            );
            if (field is null)
                Error("condition.fieldId", "Выберите поле условия.");
            else
            {
                if (!field.Operators.Contains(draft.Condition!.Operator))
                    Error("condition.operator", "Выберите оператор поля.");
                if (field.Unit != draft.Condition.Unit)
                    Error("condition.unit", "Единица не соответствует полю.");
                if (
                    draft.Condition.Threshold is null
                    || draft.Condition.Threshold < field.Min
                    || draft.Condition.Threshold > field.Max
                )
                    Error("condition.threshold", $"Допустимо от {field.Min} до {field.Max}.");
            }
        }
        else if (
            draft.ConditionType == "subtask_incomplete"
            && (draft.TypeId != "execution" || draft.SourceId != "1c-do")
        )
            Error("conditionType", "Тип и источник не соответствуют проектной настройке.");
        else if (draft.Condition is not null)
            Error("condition.fieldId", "Для проектной настройки условие не задано.");

        var normalizedParams = ValidateParameters(draft.ConditionType, draft.Params, Error);
        var action = RuleCatalog.Actions.FirstOrDefault(item => item.Id == draft.Action?.Kind);
        if (action is null || !action.TypeIds.Contains(draft.TypeId))
            Error("action.kind", "Выберите действие для типа правила.");
        if (action?.WeightRange is { } range)
        {
            var weight = draft.Action?.WeightPoints;
            if (
                weight is null
                || weight < range.Min
                || weight > range.Max
                || decimal.Round(weight.Value, 2) != weight.Value
            )
                Error("action.weightPoints", "Укажите вес от 0 до 100 с точностью до двух знаков.");
        }
        else if (action is not null && draft.Action?.WeightPoints is not null)
            Error("action.weightPoints", "Для этого действия вес не применяется.");

        if (!RuleCatalog.Severities.Any(item => item.Id == draft.Severity))
            Error("severity", "Выберите критичность.");
        else if (
            !errors.ContainsKey("action.weightPoints")
            && action?.Id == "score"
            && draft.Action?.WeightPoints is decimal weight
        )
        {
            (decimal Min, decimal Max) recommended = draft.Severity switch
            {
                "observation" => (0m, 0m),
                "low" => (1m, 2m),
                "medium" => (3m, 4m),
                "high" => (5m, 7m),
                "critical" => (10m, 10m),
                _ => (0m, 100m),
            };
            if (weight < recommended.Min || weight > recommended.Max)
                warnings.Add(
                    new(
                        "severity_weight_mismatch",
                        "action.weightPoints",
                        "Вес не соответствует рекомендованному диапазону критичности."
                    )
                );
        }
        if (draft.ValidFrom.HasValue && draft.ValidTo.HasValue && draft.ValidTo < draft.ValidFrom)
            Error("validTo", "Дата окончания раньше даты начала.");

        var departments = await ValidateScopeAsync(
            draft.Scope?.DepartmentIds,
            "scope.departmentIds",
            directory.ExistingDepartmentIdsAsync,
            Error,
            cancellationToken
        );
        var roles = await ValidateScopeAsync(
            draft.Scope?.RoleIds,
            "scope.roleIds",
            directory.ExistingRoleIdsAsync,
            Error,
            cancellationToken
        );
        var normalized =
            errors.Count == 0
                ? draft with
                {
                    Params = normalizedParams,
                    Scope = new RuleScope(departments, roles),
                }
                : null;
        return new RuleValidationResult(errors, warnings, normalized);
    }

    private static async Task<IReadOnlyList<string>?> ValidateScopeAsync(
        IReadOnlyList<string>? values,
        string key,
        Func<IReadOnlyCollection<Guid>, CancellationToken, Task<IReadOnlySet<Guid>>> lookup,
        Action<string, string> error,
        CancellationToken cancellationToken
    )
    {
        if (values is null || values.Count == 0)
        {
            error(key, "Выберите область применения.");
            return null;
        }
        if (values.Count == 1 && values[0] == "*")
            return ["*"];
        var ids = new HashSet<Guid>();
        foreach (var value in values)
        {
            if (!Guid.TryParse(value, out var id) || id == Guid.Empty)
            {
                error(key, "Укажите существующие UUID или отдельное значение *.");
                return null;
            }
            ids.Add(id);
        }
        var existing = await lookup(ids, cancellationToken);
        if (!ids.SetEquals(existing))
            error(key, "Область содержит неизвестный идентификатор.");
        return ids.Select(id => id.ToString()).OrderBy(id => id, StringComparer.Ordinal).ToArray();
    }

    private static JsonElement ValidateParameters(
        string? conditionType,
        JsonElement value,
        Action<string, string> error
    )
    {
        JsonObject obj;
        if (value.ValueKind == JsonValueKind.Undefined)
            obj = new JsonObject();
        else if (value.ValueKind == JsonValueKind.Object)
            obj = JsonNode.Parse(value.GetRawText())!.AsObject();
        else
        {
            error("params", "Параметры должны быть объектом.");
            return JsonSerializer.SerializeToElement(new { });
        }
        var allowed = conditionType switch
        {
            "late_arrival" => new[] { "shift", "category", "checkEarlyLeave" },
            "absence_on_workplace" => new[] { "workHoursOnly", "minGapToMergeMin" },
            "task_overdue" => new[] { "graceMin" },
            "access_denied_repeat" => new[] { "windowHours" },
            _ => Array.Empty<string>(),
        };
        foreach (var property in obj)
            if (!allowed.Contains(property.Key))
                error($"params.{property.Key}", "Неизвестный параметр.");
        switch (conditionType)
        {
            case "late_arrival":
                if (!obj.ContainsKey("shift"))
                    obj["shift"] = new JsonObject { ["mode"] = "schedule" };
                if (!obj.ContainsKey("category"))
                    obj["category"] = "auto";
                if (!obj.ContainsKey("checkEarlyLeave"))
                    obj["checkEarlyLeave"] = false;
                if (obj["shift"] is not JsonObject shift)
                    error("params.shift", "Укажите параметры смены.");
                else
                {
                    var mode = GetString(shift["mode"]);
                    if (mode is not ("schedule" or "fixed"))
                        error("params.shift.mode", "Укажите schedule или fixed.");
                    if (shift.Any(property => property.Key is not ("mode" or "start")))
                        error("params.shift", "Неизвестный параметр смены.");
                    if (mode == "schedule" && shift.ContainsKey("start"))
                        error("params.shift.start", "Время недопустимо для графика.");
                    if (
                        mode == "fixed"
                        && !TimeOnly.TryParseExact(
                            GetString(shift["start"]),
                            "HH:mm",
                            CultureInfo.InvariantCulture,
                            DateTimeStyles.None,
                            out _
                        )
                    )
                        error("params.shift.start", "Укажите время в формате HH:mm.");
                }
                if (GetString(obj["category"]) is not ("A" or "B" or "auto"))
                    error("params.category", "Укажите A, B или auto.");
                if (!IsBoolean(obj["checkEarlyLeave"], false))
                    error("params.checkEarlyLeave", "Ранний уход пока недоступен.");
                break;
            case "absence_on_workplace":
                if (!obj.ContainsKey("workHoursOnly"))
                    obj["workHoursOnly"] = true;
                if (!obj.ContainsKey("minGapToMergeMin"))
                    obj["minGapToMergeMin"] = 2;
                if (!IsBoolean(obj["workHoursOnly"], null))
                    error("params.workHoursOnly", "Укажите логическое значение.");
                ValidateInteger(obj["minGapToMergeMin"], 0, "params.minGapToMergeMin", error);
                break;
            case "task_overdue":
                if (!obj.ContainsKey("graceMin"))
                    obj["graceMin"] = 0;
                ValidateInteger(obj["graceMin"], 0, "params.graceMin", error);
                break;
            case "access_denied_repeat":
                if (!obj.ContainsKey("windowHours"))
                    obj["windowHours"] = 24;
                ValidateInteger(obj["windowHours"], 1, "params.windowHours", error);
                break;
        }
        return JsonSerializer.SerializeToElement(obj);
    }

    private static string? GetString(JsonNode? value) =>
        value is JsonValue item && item.TryGetValue<string>(out var text) ? text : null;

    private static bool IsBoolean(JsonNode? value, bool? required) =>
        value is JsonValue item
        && item.TryGetValue<bool>(out var result)
        && (!required.HasValue || result == required.Value);

    private static void ValidateInteger(
        JsonNode? value,
        int minimum,
        string key,
        Action<string, string> error
    )
    {
        if (
            value is not JsonValue item
            || !item.TryGetValue<int>(out var number)
            || number < minimum
        )
            error(key, $"Укажите целое число не меньше {minimum}.");
    }
}
