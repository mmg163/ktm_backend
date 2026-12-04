using System.Globalization;
using Ktm.Api.Authentication;
using Ktm.Shared;

namespace Ktm.Api.Rules;

internal static class RulesReadEndpoints
{
    internal static void MapRulesReadEndpoints(this IEndpointRouteBuilder endpoints)
    {
        var group = endpoints.MapGroup("/api/v1/rules").WithTags("rules").RequireAuthorization(Policies.RulesRead);
        group.ProducesProblem(401).ProducesProblem(403);
        group.MapGet("", ListAsync).WithName("ListRules").Produces<RulePage>().ProducesProblem(400);
        group.MapGet("/catalog", CatalogAsync).WithName("GetRulesCatalog");
        group.MapGet("/{id}", GetAsync).WithName("GetRule").Produces<RuleResponse>().ProducesProblem(404);
        group.MapGet("/{id}/history", HistoryAsync).WithName("GetRuleHistory")
            .Produces<RuleHistoryPage>().ProducesProblem(400).ProducesProblem(404);
        group.MapGet("/{id}/versions/{version:int}", VersionAsync).WithName("GetRuleVersion")
            .Produces<RuleResponse>().ProducesProblem(404);
    }

    private static async Task<IResult> ListAsync(string? status, string? source, string? category, string? q,
        string? page, string? pageSize, IAccessScopeAccessor scopes, RuleReadService rules, HttpContext http, CancellationToken ct)
    {
        if (status is not (null or "active" or "disabled")) return Invalid(http, "status");
        if (source is not (null or "skud" or "cv" or "1c-do")) return Invalid(http, "source");
        if (category is not (null or "presence" or "execution" or "access")) return Invalid(http, "category");
        if (!TryPage(page, 1, out var number)) return Invalid(http, "page");
        if (!TryPage(pageSize, 20, out var size) || size > 100) return Invalid(http, "pageSize");
        var scope = await scopes.GetAsync(ct);
        return scope is null ? Results.Forbid() : Results.Ok(await rules.ListAsync(scope, status, source, category, q, number, size, ct));
    }

    private static async Task<IResult> CatalogAsync(IAccessScopeAccessor scopes, RuleReadService rules, CancellationToken ct)
    {
        var scope = await scopes.GetAsync(ct);
        return scope is null ? Results.Forbid() : Results.Ok(await rules.CatalogAsync(scope, ct));
    }

    private static async Task<IResult> GetAsync(string id, IAccessScopeAccessor scopes, RuleReadService rules, CancellationToken ct)
    {
        var scope = await scopes.GetAsync(ct);
        if (scope is null) return Results.Forbid();
        var rule = await rules.GetAsync(scope, id, null, ct);
        return rule is null ? Missing() : Results.Ok(rule);
    }

    private static async Task<IResult> VersionAsync(string id, int version, IAccessScopeAccessor scopes, RuleReadService rules, CancellationToken ct)
    {
        var scope = await scopes.GetAsync(ct);
        if (scope is null) return Results.Forbid();
        var rule = await rules.GetAsync(scope, id, version, ct);
        return rule is null ? Missing() : Results.Ok(rule);
    }

    private static async Task<IResult> HistoryAsync(string id, string? page, string? pageSize,
        IAccessScopeAccessor scopes, RuleReadService rules, HttpContext http, CancellationToken ct)
    {
        if (!TryPage(page, 1, out var number)) return Invalid(http, "page");
        if (!TryPage(pageSize, 20, out var size) || size > 100) return Invalid(http, "pageSize");
        var scope = await scopes.GetAsync(ct);
        if (scope is null) return Results.Forbid();
        var history = await rules.HistoryAsync(scope, id, number, size, ct);
        return history is null ? Missing() : Results.Ok(history);
    }

    private static bool TryPage(string? value, int fallback, out int result)
    {
        result = fallback;
        return value is null || int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out result) && result > 0;
    }

    private static IResult Invalid(HttpContext http, string field) => Results.ValidationProblem(
        new Dictionary<string, string[]> { [field] = ["Недопустимое значение."] },
        type: "/problems/validation", title: "Ошибка валидации",
        extensions: new Dictionary<string, object?> { ["traceId"] = AuthEndpoints.TraceId(http) });

    private static IResult Missing() => Results.Problem(statusCode: StatusCodes.Status404NotFound,
        type: "/problems/not_found", title: "Правило не найдено");
}
