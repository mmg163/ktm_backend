using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Ktm.Api.Authentication;
using Ktm.Interpretation.Application.Rules;
using Ktm.Shared;
using Microsoft.AspNetCore.Mvc;

namespace Ktm.Api.Rules;

/// <summary>Данные новой или обновляемой версии правила.</summary>
internal sealed record RuleWriteRequest
{
    public string? Name { get; init; }
    public string? TypeId { get; init; }
    public string? SourceId { get; init; }
    public string? ConditionType { get; init; }
    public RuleCondition? Condition { get; init; }
    public JsonElement Params { get; init; } = JsonSerializer.SerializeToElement(new { });
    public RuleAction? Action { get; init; }
    public bool AutoConfirm { get; init; }
    public string? Severity { get; init; } = "medium";
    public RuleScope? Scope { get; init; }
    public DateOnly? ValidFrom { get; init; }
    public DateOnly? ValidTo { get; init; }
    public bool Retroactive { get; init; }
    public RuleCopySource? CopyOf { get; init; }
    public int? ExpectedRevision { get; init; }

    public RuleDraft ToDraft() => new(Name, TypeId, SourceId, ConditionType, Condition, Params,
        Action, AutoConfirm, Severity, Scope, ValidFrom, ValidTo, Retroactive);
}

/// <summary>Изменение состояния с проверкой ревизии.</summary>
internal sealed record ToggleRuleRequest(bool? Enabled, int? ExpectedRevision);

internal sealed record RuleRecalcResult(string Status, int? ViolationsCreated = null, int? AffectedEmployees = null);

internal interface IRuleRecalcWaiter
{
    Task<RuleRecalcResult> WaitAsync(Guid jobId, CancellationToken cancellationToken);
}

internal sealed class UnavailableRuleRecalcWaiter : IRuleRecalcWaiter
{
    public Task<RuleRecalcResult> WaitAsync(Guid jobId, CancellationToken cancellationToken) =>
        Task.FromResult(new RuleRecalcResult("unavailable"));
}

internal static class RulesWriteEndpoints
{
    internal static void MapRulesWriteEndpoints(this IEndpointRouteBuilder endpoints)
    {
        var group = endpoints.MapGroup("/api/v1/rules").WithTags("Rules");
        group.MapPost("", CreateAsync).RequireAuthorization(Policies.RulesWrite)
            .WithName("CreateRule").WithSummary("Создать правило")
            .Produces<RuleResponse>(201).ProducesValidationProblem().ProducesProblem(401)
            .ProducesProblem(403).ProducesProblem(404).ProducesProblem(409);
        group.MapPut("/{id}", UpdateAsync).RequireAuthorization(Policies.RulesWrite)
            .WithName("UpdateRule").WithSummary("Изменить правило")
            .Produces<RuleResponse>().ProducesValidationProblem().ProducesProblem(401)
            .ProducesProblem(403).ProducesProblem(404).ProducesProblem(409);
        group.MapPost("/{id}/toggle", ToggleAsync).RequireAuthorization(Policies.RulesWrite)
            .WithName("ToggleRule").WithSummary("Изменить статус правила")
            .Produces<RuleResponse>().ProducesValidationProblem().ProducesProblem(401)
            .ProducesProblem(403).ProducesProblem(404).ProducesProblem(409);
    }

    private static async Task<IResult> CreateAsync(RuleWriteRequest request, bool? enable, bool? waitRecalc,
        RuleMutationService service, IRuleRecalcWaiter waiter, IConfiguration configuration, IAccessScopeAccessor scopes,
        HttpContext http, CancellationToken cancellationToken)
    {
        var scope = await scopes.GetAsync(cancellationToken);
        if (scope is null) return Problem("forbidden", 403);
        if (request.CopyOf is { } copy && (copy.RuleId == Guid.Empty || copy.Revision is <= 0))
            return Validation("copyOf", "Укажите существующее правило и положительную ревизию.");
        var actor = new RuleMutationActor(scope.UserId, AuthEndpoints.TraceId(http));
        var result = await service.CreateAsync(request.ToDraft(), request.CopyOf, enable == true, actor, cancellationToken);
        return await CompleteAsync(result, true, waitRecalc == true, waiter, configuration, http, cancellationToken);
    }

    private static async Task<IResult> UpdateAsync(string id, RuleWriteRequest request, bool? waitRecalc,
        RuleMutationService service, IRuleRecalcWaiter waiter, IConfiguration configuration, IAccessScopeAccessor scopes,
        HttpContext http, CancellationToken cancellationToken)
    {
        var scope = await scopes.GetAsync(cancellationToken);
        if (scope is null) return Problem("forbidden", 403);
        if (!TryRevision(request.ExpectedRevision, http.Request.Headers.IfMatch, out var revision))
            return Validation("expectedRevision", "Передайте согласованную положительную ревизию.");
        var actor = new RuleMutationActor(scope.UserId, AuthEndpoints.TraceId(http));
        var result = await service.UpdateAsync(id, request.ToDraft(), revision, actor, cancellationToken);
        return await CompleteAsync(result, false, waitRecalc == true, waiter, configuration, http, cancellationToken);
    }

    private static async Task<IResult> ToggleAsync(string id, ToggleRuleRequest request, bool? waitRecalc,
        RuleMutationService service, IRuleRecalcWaiter waiter, IConfiguration configuration, IAccessScopeAccessor scopes,
        HttpContext http, CancellationToken cancellationToken)
    {
        var scope = await scopes.GetAsync(cancellationToken);
        if (scope is null) return Problem("forbidden", 403);
        if (request.Enabled is null) return Validation("status", "Укажите требуемый статус.");
        if (request.ExpectedRevision is null or <= 0)
            return Validation("expectedRevision", "Передайте положительную ревизию.");
        var actor = new RuleMutationActor(scope.UserId, AuthEndpoints.TraceId(http));
        var result = await service.ToggleAsync(id, request.Enabled.Value, request.ExpectedRevision.Value, actor, cancellationToken);
        return await CompleteAsync(result, false, waitRecalc == true, waiter, configuration, http, cancellationToken);
    }

    internal static bool TryRevision(int? body, Microsoft.Extensions.Primitives.StringValues header, out int revision)
    {
        revision = 0;
        int? fromHeader = null;
        if (header.Count > 0)
        {
            if (header.Count != 1) return false;
            var value = header.ToString();
            if (value.Length < 3 || value[0] != '"' || value[^1] != '"' ||
                !int.TryParse(value.AsSpan(1, value.Length - 2), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) || parsed <= 0)
                return false;
            fromHeader = parsed;
        }
        if (body is <= 0 || (body is null && fromHeader is null) || (body is not null && fromHeader is not null && body != fromHeader))
            return false;
        revision = body ?? fromHeader!.Value;
        return true;
    }

    internal static async Task<IResult> CompleteAsync(RuleMutationResult result, bool created, bool waitRecalc,
        IRuleRecalcWaiter waiter, IConfiguration configuration, HttpContext http, CancellationToken cancellationToken)
    {
        if (!result.Succeeded)
        {
            if (result.Error == "validation")
                return Results.ValidationProblem(result.Errors.ToDictionary(item => item.Key, item => item.Value), type: "/problems/validation");
            if (result.Error == "not_found") return Problem("not_found", 404);
            var extensions = new Dictionary<string, object?>();
            if (result.Current is not null)
            {
                if (result.Error == "conflict") extensions["current"] = RuleResponseMapper.FromSnapshot(result.Current);
                else if (result.Error == "rule_overlap") extensions["conflictingRuleId"] = result.Current.Id;
            }
            return Results.Problem(statusCode: 409, title: result.Error, type: "/problems/" + result.Error, extensions: extensions);
        }

        var rule = result.Rule!;
        var actorName = http.User.FindFirst("name")?.Value ?? string.Empty;
        var actor = rule.ChangedBy.HasValue ? new RuleActorResponse(rule.ChangedBy.Value, actorName) : null;
        var json = JsonSerializer.SerializeToNode(RuleResponseMapper.FromSnapshot(rule, actor), JsonSerializerOptions.Web)!.AsObject();
        if (result.Warnings.Count != 0) json["warnings"] = JsonSerializer.SerializeToNode(result.Warnings, JsonSerializerOptions.Web);
        if (result.RecalcJobId is Guid jobId) http.Response.Headers["X-Recalc-Job-Id"] = jobId.ToString();
        if (waitRecalc)
        {
            RuleRecalcResult recalc;
            if (result.RecalcJobId is not Guid currentJob) recalc = new RuleRecalcResult("unavailable");
            else
            {
                var seconds = configuration.GetValue<int?>("Rules:WaitRecalcTimeoutSec") ?? 10;
                if (seconds <= 0) seconds = 10;
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(TimeSpan.FromSeconds(seconds));
                try
                {
                    recalc = await waiter.WaitAsync(currentJob, timeout.Token).WaitAsync(timeout.Token);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    recalc = new RuleRecalcResult("pending");
                }
            }
            json["recalc"] = JsonSerializer.SerializeToNode(recalc, JsonSerializerOptions.Web);
        }
        return created ? Results.Created($"/api/v1/rules/{rule.Id}", json) : Results.Ok(json);
    }

    private static IResult Validation(string key, string message) => Results.ValidationProblem(
        new Dictionary<string, string[]> { [key] = [message] }, type: "/problems/validation");

    private static IResult Problem(string code, int status) => Results.Problem(statusCode: status,
        title: code, type: "/problems/" + code);
}
