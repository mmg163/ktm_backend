using System.Data.Common;
using System.Text.Json.Nodes;
using Ktm.Api.Authentication;
using Ktm.Shared;
using Microsoft.OpenApi;

namespace Ktm.Api.Access;

internal static class BindingEndpoints
{
    private static readonly string[] Sources = ["skud", "cv", "1c-do", "isecure"];

    internal static void MapBindingEndpoints(this IEndpointRouteBuilder app)
    {
        var rules = app.MapGroup("/api/v1/binding-rules").WithTags("binding-rules")
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable)
            .WithMetadata(new EmployeeEndpointMetadata()).AddEndpointFilter(HandleProblemsAsync);
        rules.MapGet("", ListRulesAsync).RequireAuthorization(Policies.BindingRead)
            .WithName("ListBindingRules").Produces<BindingRulePage>().ProducesProblem(400).ProducesProblem(401).ProducesProblem(403)
            .AddOpenApiOperationTransformer((operation, _, _) =>
            {
                SetCommonQuerySchemas(operation);
                SetParameterSchema(operation, "deviceId", new OpenApiSchema { Type = JsonSchemaType.String, MinLength = 1, MaxLength = 128 });
                SetParameterSchema(operation, "active", new OpenApiSchema { Type = JsonSchemaType.Boolean });
                return Task.CompletedTask;
            });
        rules.MapPost("", CreateRuleAsync).RequireAuthorization(Policies.AdminOnly)
            .WithName("CreateBindingRule").Produces<BindingRuleResponse>(201).ProducesProblem(400).ProducesProblem(401).ProducesProblem(403).ProducesProblem(409);
        rules.MapPut("/{id:guid}", ReplaceRuleAsync).RequireAuthorization(Policies.AdminOnly)
            .WithName("ReplaceBindingRule").Produces<BindingRuleResponse>().ProducesProblem(400).ProducesProblem(401).ProducesProblem(403).ProducesProblem(404).ProducesProblem(409);
        rules.MapDelete("/{id:guid}", DeleteRuleAsync).RequireAuthorization(Policies.AdminOnly)
            .WithName("DeactivateBindingRule").Produces(204).ProducesProblem(401).ProducesProblem(403).ProducesProblem(404);
        var bindings = app.MapGroup("/api/v1/bindings").WithTags("bindings")
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable)
            .WithMetadata(new EmployeeEndpointMetadata()).AddEndpointFilter(HandleProblemsAsync);
        bindings.MapGet("/unmatched", ListUnmatchedAsync).RequireAuthorization(Policies.BindingRead)
            .WithName("ListUnmatchedBindings").Produces<UnmatchedBindingPage>().ProducesProblem(400).ProducesProblem(401).ProducesProblem(403)
            .AddOpenApiOperationTransformer((operation, _, _) =>
            {
                SetCommonQuerySchemas(operation);
                SetParameterSchema(operation, "status", new OpenApiSchema
                {
                    Type = JsonSchemaType.String,
                    Enum = [JsonValue.Create("ambiguous"), JsonValue.Create("unmatched")]
                });
                SetParameterSchema(operation, "from", new OpenApiSchema { Type = JsonSchemaType.String, Format = "date-time", Pattern = "Z$" });
                SetParameterSchema(operation, "to", new OpenApiSchema { Type = JsonSchemaType.String, Format = "date-time", Pattern = "Z$" });
                return Task.CompletedTask;
            });
        bindings.MapPost("/resolve", ResolveAsync).RequireAuthorization(Policies.AdminOnly)
            .WithName("ResolveBinding").Produces<ResolveBindingResponse>(202).ProducesProblem(400).ProducesProblem(401).ProducesProblem(403).ProducesProblem(409);
    }

    private static void SetCommonQuerySchemas(OpenApiOperation operation)
    {
        SetParameterSchema(operation, "source", new OpenApiSchema
        {
            Type = JsonSchemaType.String,
            Enum = Sources.Select(source => (JsonNode)JsonValue.Create(source)!).ToArray()
        });
        SetParameterSchema(operation, "page", new OpenApiSchema
        {
            Type = JsonSchemaType.Integer, Format = "int32", Minimum = "1", Default = JsonValue.Create(1)
        });
        SetParameterSchema(operation, "pageSize", new OpenApiSchema
        {
            Type = JsonSchemaType.Integer, Format = "int32", Minimum = "1", Maximum = "200", Default = JsonValue.Create(20)
        });
    }

    private static void SetParameterSchema(OpenApiOperation operation, string name, OpenApiSchema schema)
    {
        if (operation.Parameters?.OfType<OpenApiParameter>().FirstOrDefault(parameter => parameter.Name == name) is { } parameter)
            parameter.Schema = schema;
    }

    private static async Task<IResult> ListRulesAsync(string? source, string? deviceId, string? active,
        string? page, string? pageSize, BindingApiService service, CancellationToken ct)
    {
        var (number, size) = Pagination(page, pageSize);
        if (source is not null && !Sources.Contains(source, StringComparer.Ordinal) ||
            deviceId is not null && (string.IsNullOrWhiteSpace(deviceId) || deviceId.Length > 128) ||
            active is not null && !bool.TryParse(active, out _)) throw Invalid();
        bool? activeValue = active is null ? null : bool.Parse(active);
        return Results.Ok(await service.ListRulesAsync(source, deviceId, activeValue, number, size, ct));
    }

    private static async Task<IResult> CreateRuleAsync(CreateBindingRuleRequest request, HttpContext http,
        IAccessScopeAccessor scopes, BindingApiService service, TimeProvider time, CancellationToken ct)
    {
        var from = request.ValidFrom ?? time.GetUtcNow();
        ValidateRule(request.Name, request.Source, request.DeviceId, from, request.ValidTo, true, request.EmployeeIds);
        var actor = await ActorAsync(scopes, ct);
        var result = await service.SaveRuleAsync(null, request.Name!, request.Source!, request.DeviceId!, request.WorkplaceLabel,
            from, request.ValidTo, true, request.EmployeeIds!, actor, AuthEndpoints.TraceId(http), ct);
        return Results.Created($"/api/v1/binding-rules/{result.RuleId}", result);
    }

    private static async Task<IResult> ReplaceRuleAsync(Guid id, ReplaceBindingRuleRequest request, HttpContext http,
        IAccessScopeAccessor scopes, BindingApiService service, CancellationToken ct)
    {
        if (request.ValidFrom is null || request.IsActive is null) throw Invalid();
        ValidateRule(request.Name, request.Source, request.DeviceId, request.ValidFrom.Value,
            request.ValidTo, request.IsActive.Value, request.EmployeeIds);
        var actor = await ActorAsync(scopes, ct);
        return Results.Ok(await service.SaveRuleAsync(id, request.Name!, request.Source!, request.DeviceId!, request.WorkplaceLabel,
            request.ValidFrom.Value, request.ValidTo, request.IsActive.Value, request.EmployeeIds!, actor, AuthEndpoints.TraceId(http), ct));
    }

    private static async Task<IResult> DeleteRuleAsync(Guid id, HttpContext http, IAccessScopeAccessor scopes,
        BindingApiService service, CancellationToken ct)
    {
        await service.DeleteRuleAsync(id, await ActorAsync(scopes, ct), AuthEndpoints.TraceId(http), ct);
        return Results.NoContent();
    }

    private static async Task<IResult> ListUnmatchedAsync(string? source, string? status, string? from, string? to,
        string? page, string? pageSize, BindingQueueService service, TimeProvider time, CancellationToken ct)
    {
        var (number, size) = Pagination(page, pageSize);
        if (source is not null && !Sources.Contains(source, StringComparer.Ordinal) ||
            status is not null && status is not ("ambiguous" or "unmatched")) throw Invalid();
        var until = to is null ? time.GetUtcNow() : ParseUtc(to);
        if (from is null && until < DateTimeOffset.MinValue.AddDays(7)) throw Invalid();
        var since = from is null ? until.AddDays(-7) : ParseUtc(from);
        if (since >= until) throw Invalid();
        return Results.Ok(await service.ListAsync(source, status, since, until, number, size, ct));
    }

    private static async Task<IResult> ResolveAsync(ResolveBindingRequest request, HttpContext http,
        IAccessScopeAccessor scopes, BindingApiService service, CancellationToken ct)
    {
        if (request.Source is null || !Sources.Contains(request.Source, StringComparer.Ordinal) ||
            string.IsNullOrWhiteSpace(request.ExternalPersonId) || request.ExternalPersonId.Length > 128 ||
            request.EmployeeId is null || request.EmployeeId == Guid.Empty || request.ValidFrom is null ||
            request.ValidFrom.Value.Offset != TimeSpan.Zero) throw Invalid();
        var result = await service.ResolveAsync(request, await ActorAsync(scopes, ct), AuthEndpoints.TraceId(http), ct);
        return Results.Accepted(value: result);
    }

    private static void ValidateRule(string? name, string? source, string? deviceId, DateTimeOffset from,
        DateTimeOffset? to, bool active, Guid[]? employeeIds)
    {
        if (string.IsNullOrWhiteSpace(name) ||
            source is null ||
            !Sources.Contains(source, StringComparer.Ordinal) ||
            string.IsNullOrWhiteSpace(deviceId) ||
            deviceId.Length > 128 ||
            from.Offset != TimeSpan.Zero ||
            (to is { } end && (end.Offset != TimeSpan.Zero || (active && end <= from))) ||
            employeeIds is null ||
            employeeIds.Length == 0 ||
            employeeIds.Any(id => id == Guid.Empty) ||
            employeeIds.Distinct().Count() != employeeIds.Length)
            throw Invalid();
    }

    private static (int Page, int Size) Pagination(string? page, string? pageSize)
    {
        var number = page is null ? 1 : int.TryParse(page, out var p) ? p : 0;
        var size = pageSize is null ? 20 : int.TryParse(pageSize, out var s) ? s : 0;
        if (number < 1 || size is < 1 or > 200 || (long)(number - 1) * size > int.MaxValue) throw Invalid();
        return (number, size);
    }

    private static DateTimeOffset ParseUtc(string value) => value.EndsWith('Z') &&
        DateTimeOffset.TryParse(value, out var result) && result.Offset == TimeSpan.Zero ? result : throw Invalid();
    private static EmployeeOperationException Invalid() => new(400, "validation-failed");
    private static async Task<Guid> ActorAsync(IAccessScopeAccessor scopes, CancellationToken ct) =>
        (await scopes.GetAsync(ct))?.UserId ?? throw new EmployeeOperationException(403, "forbidden");

    private static async ValueTask<object?> HandleProblemsAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        try { return await next(context); }
        catch (EmployeeOperationException exception)
        {
            return Results.Problem(statusCode: exception.StatusCode, title: exception.Code, type: "/problems/" + exception.Code,
                extensions: new Dictionary<string, object?> { ["traceId"] = AuthEndpoints.TraceId(context.HttpContext) });
        }
        catch (DbException exception) when (exception.IsTransient)
        {
            return Results.Problem(statusCode: 503, title: "binding-unavailable", type: "/problems/binding-unavailable",
                extensions: new Dictionary<string, object?> { ["traceId"] = AuthEndpoints.TraceId(context.HttpContext) });
        }
    }
}
