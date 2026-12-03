using System.Text.Json;
using Ktm.Interpretation.Application.Rules;
using Xunit;

namespace Ktm.Interpretation.Tests;

public sealed class RuleValidatorTests
{
    private static readonly Guid DepartmentId = Guid.Parse("aaaa0000-0000-0000-0000-000000000001");
    private static readonly Guid RoleId = Guid.Parse("bbbb0000-0000-0000-0000-000000000001");

    private static RuleDraft Valid() => new("Опоздание", "presence", "skud", "late_arrival",
        new("lateMinutes", "gt", 5, "мин"), Json("{}"), new("score", 2), false,
        "low", new([DepartmentId.ToString()], [RoleId.ToString()]), null, null, false);
    private static JsonElement Json(string value) => JsonSerializer.Deserialize<JsonElement>(value);
    private static RuleValidator Validator() => new(new DirectoryLookup());

    [Fact]
    public async Task Validate_ValidRule_NormalizesDefaultsAndScope()
    {
        var result = await Validator().ValidateAsync(Valid(), CancellationToken.None);
        Assert.True(result.IsValid);
        Assert.Empty(result.Warnings);
        Assert.Equal("schedule", result.Normalized!.Params.GetProperty("shift").GetProperty("mode").GetString());
        Assert.Equal("auto", result.Normalized.Params.GetProperty("category").GetString());
        Assert.False(result.Normalized.Params.GetProperty("checkEarlyLeave").GetBoolean());
        Assert.Equal([DepartmentId.ToString()], result.Normalized.Scope!.DepartmentIds);
    }

    [Theory]
    [InlineData(-1, false)]
    [InlineData(0, true)]
    [InlineData(240, true)]
    [InlineData(241, false)]
    public async Task Validate_LateThreshold_UsesInclusiveCatalogRange(int threshold, bool valid)
    {
        var draft = Valid() with { Condition = Valid().Condition! with { Threshold = threshold } };
        var result = await Validator().ValidateAsync(draft, CancellationToken.None);
        Assert.Equal(valid, result.IsValid);
        Assert.Equal(!valid, result.Errors.ContainsKey("condition.threshold"));
    }

    [Theory]
    [InlineData("field", "condition.fieldId")]
    [InlineData("operator", "condition.operator")]
    [InlineData("unit", "condition.unit")]
    [InlineData("category", "typeId")]
    [InlineData("source", "sourceId")]
    [InlineData("conditionType", "conditionType")]
    [InlineData("name", "name")]
    [InlineData("severity", "severity")]
    public async Task Validate_InvalidField_ReportsExpectedKey(string field, string expected)
    {
        var draft = Valid();
        draft = field switch
        {
            "field" => draft with { Condition = draft.Condition! with { FieldId = "missing" } },
            "operator" => draft with { Condition = draft.Condition! with { Operator = "lt" } },
            "unit" => draft with { Condition = draft.Condition! with { Unit = "сек" } },
            "category" => draft with { TypeId = "execution" },
            "source" => draft with { SourceId = "cv" },
            "conditionType" => draft with { ConditionType = "unknown" },
            "name" => draft with { Name = new string('a', 121) },
            "severity" => draft with { Severity = "unknown" },
            _ => throw new InvalidOperationException()
        };
        var result = await Validator().ValidateAsync(draft, CancellationToken.None);
        Assert.Contains(expected, result.Errors.Keys);
    }

    [Theory]
    [InlineData("score", null, "action.weightPoints")]
    [InlineData("score", -1, "action.weightPoints")]
    [InlineData("score", 101, "action.weightPoints")]
    [InlineData("signal", 1, "action.weightPoints")]
    [InlineData("incident", null, "action.kind")]
    [InlineData("unknown", null, "action.kind")]
    public async Task Validate_Action_InvalidCombinationReportsKey(string kind, int? weight, string expected)
    {
        var result = await Validator().ValidateAsync(Valid() with { Action = new(kind, weight) }, CancellationToken.None);
        Assert.Contains(expected, result.Errors.Keys);
    }

    [Fact]
    public async Task Validate_WeightOutsideSeverityRange_WarnsWithoutError()
    {
        var result = await Validator().ValidateAsync(Valid() with { Action = new("score", 10) }, CancellationToken.None);
        Assert.True(result.IsValid);
        var warning = Assert.Single(result.Warnings);
        Assert.Equal("severity_weight_mismatch", warning.Code);
        Assert.Equal("action.weightPoints", warning.Field);
    }

    [Theory]
    [InlineData("{}", true, null)]
    [InlineData("{\"shift\":{\"mode\":\"fixed\",\"start\":\"08:00\"}}", true, null)]
    [InlineData("{\"shift\":{\"mode\":\"fixed\"}}", false, "params.shift.start")]
    [InlineData("{\"shift\":{\"mode\":\"fixed\",\"start\":\"24:00\"}}", false, "params.shift.start")]
    [InlineData("{\"shift\":{\"mode\":\"schedule\",\"start\":\"08:00\"}}", false, "params.shift.start")]
    [InlineData("{\"category\":\"C\"}", false, "params.category")]
    [InlineData("{\"checkEarlyLeave\":true}", false, "params.checkEarlyLeave")]
    [InlineData("{\"category\":null}", false, "params.category")]
    [InlineData("{\"unexpected\":1}", false, "params.unexpected")]
    public async Task Validate_LateParameters_EnforcesSchema(string parameters, bool valid, string? expectedKey)
    {
        var result = await Validator().ValidateAsync(Valid() with { Params = Json(parameters) }, CancellationToken.None);
        Assert.Equal(valid, result.IsValid);
        if (expectedKey is not null) Assert.Contains(expectedKey, result.Errors.Keys);
    }

    [Theory]
    [InlineData("absence_on_workplace", "cv", "absenceMinutes", "мин", 1, "{\"minGapToMergeMin\":-1}", "params.minGapToMergeMin")]
    [InlineData("absence_on_workplace", "cv", "absenceMinutes", "мин", 481, "{}", "condition.threshold")]
    [InlineData("task_overdue", "1c-do", "overdueDays", "дн", 31, "{}", "condition.threshold")]
    [InlineData("task_overdue", "1c-do", "overdueMinutes", "мин", 1, "{\"graceMin\":-1}", "params.graceMin")]
    public async Task Validate_OtherConditions_UsesMatchingFieldAndParameters(string type, string source, string field, string unit, int threshold, string parameters, string expected)
    {
        var category = type == "task_overdue" ? "execution" : "presence";
        var draft = Valid() with { TypeId = category, SourceId = source, ConditionType = type,
            Condition = new(field, "gte", threshold, unit), Params = Json(parameters) };
        var result = await Validator().ValidateAsync(draft, CancellationToken.None);
        Assert.Contains(expected, result.Errors.Keys);
    }

    [Fact]
    public async Task Validate_ScopeWildcardAndRealIds_RejectsMixedAndUnknownIds()
    {
        var mixed = await Validator().ValidateAsync(Valid() with { Scope = new(["*", DepartmentId.ToString()], ["*"]) }, CancellationToken.None);
        Assert.Contains("scope.departmentIds", mixed.Errors.Keys);
        var unknown = await Validator().ValidateAsync(Valid() with { Scope = new(["*"], [Guid.NewGuid().ToString()]) }, CancellationToken.None);
        Assert.Contains("scope.roleIds", unknown.Errors.Keys);
        var wildcard = await Validator().ValidateAsync(Valid() with { Scope = new(["*"], ["*"]) }, CancellationToken.None);
        Assert.True(wildcard.IsValid);
    }

    [Fact]
    public async Task Validate_DateRange_RejectsEndBeforeStart()
    {
        var result = await Validator().ValidateAsync(Valid() with { ValidFrom = new DateOnly(2026, 12, 4), ValidTo = new DateOnly(2026, 12, 3) }, CancellationToken.None);
        Assert.Contains("validTo", result.Errors.Keys);
    }

    [Fact]
    public async Task Validate_EmptyOrNullScope_ReportsBothFields()
    {
        var result = await Validator().ValidateAsync(Valid() with { Scope = new([], null) }, CancellationToken.None);
        Assert.Contains("scope.departmentIds", result.Errors.Keys);
        Assert.Contains("scope.roleIds", result.Errors.Keys);
    }

    [Fact]
    public async Task Validate_ProjectDraft_AcceptsEmptyConditionAndRejectsIncorrectSource()
    {
        var draft = Valid() with { TypeId = "execution", SourceId = "1c-do", ConditionType = "subtask_incomplete", Condition = null };
        var valid = await Validator().ValidateAsync(draft, CancellationToken.None);
        Assert.True(valid.IsValid);
        var invalid = await Validator().ValidateAsync(draft with { SourceId = "skud" }, CancellationToken.None);
        Assert.Contains("conditionType", invalid.Errors.Keys);
    }

    [Theory]
    [InlineData("{\"windowHours\":0}", false)]
    [InlineData("{\"windowHours\":1}", true)]
    [InlineData("{}", true)]
    public async Task Validate_ProjectAccessCondition_ValidatesWindow(string parameters, bool valid)
    {
        var draft = Valid() with { TypeId = "access", SourceId = "skud", ConditionType = "access_denied_repeat",
            Condition = new("deniedCount", "gt", 1, "раз"), Action = new("incident", null), Params = Json(parameters) };
        var result = await Validator().ValidateAsync(draft, CancellationToken.None);
        Assert.Equal(valid, result.IsValid);
        if (!valid) Assert.Contains("params.windowHours", result.Errors.Keys);
    }

    [Fact]
    public async Task Validate_WeightWithMoreThanTwoDecimals_ReportsPrecisionError()
    {
        var result = await Validator().ValidateAsync(Valid() with { Action = new("score", 1.001m) }, CancellationToken.None);
        Assert.Contains("action.weightPoints", result.Errors.Keys);
    }

    [Fact]
    public async Task Validate_ExplicitNullParams_IsNotAnObject()
    {
        var result = await Validator().ValidateAsync(Valid() with { Params = Json("null") }, CancellationToken.None);
        Assert.Contains("params", result.Errors.Keys);
    }
    private sealed class DirectoryLookup : IRuleDirectoryLookup
    {
        public Task<IReadOnlySet<Guid>> ExistingDepartmentIdsAsync(IReadOnlyCollection<Guid> ids, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlySet<Guid>>(ids.Where(id => id == DepartmentId).ToHashSet());
        public Task<IReadOnlySet<Guid>> ExistingRoleIdsAsync(IReadOnlyCollection<Guid> ids, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlySet<Guid>>(ids.Where(id => id == RoleId).ToHashSet());
    }
}
