using System.Data.Common;
using System.Text.Json;
using Ktm.Api.Authentication;
using Ktm.Directory.Application;
using Ktm.Shared;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace Ktm.Api.Access;

internal static class EmployeeEndpoints
{
    internal static void AddEmployeeProfiles(this WebApplicationBuilder builder)
    {
        builder.Services.AddMemoryCache();
        builder.Services.AddScoped<EmployeeSearchRatingService>();
        builder.Services.AddScoped<IEmployeeSearchService, EmployeeSearchService>();
        builder.Services.AddScoped<IEmployeeCardService, EmployeeCardService>();
        builder.Services.AddScoped<IEmployeeMutationService, EmployeeMutationService>();
        builder.Services.AddScoped<IEmployeeDuplicateService, EmployeeDuplicateService>();
        builder.Services.AddOptions<CameraOptions>().BindConfiguration("Cameras")
            .Validate(options => Uri.TryCreate(options.BaseUrl, UriKind.Absolute, out var address) &&
                address.Scheme is "http" or "https" && options.CacheSeconds > 0,
                "Cameras:BaseUrl must be an HTTP(S) URL and Cameras:CacheSeconds must be positive.")
            .ValidateOnStart();
        builder.Services.AddHttpClient<ICameraDirectory, CvCameraDirectory>((services, client) =>
        {
            var options = services.GetRequiredService<IOptions<CameraOptions>>().Value;
            client.BaseAddress = new Uri(options.BaseUrl.TrimEnd('/') + '/');
            client.Timeout = TimeSpan.FromSeconds(5);
        });
    }

    internal static void MapEmployeeEndpoints(this IEndpointRouteBuilder endpoints)
    {
        var group = endpoints.MapGroup("/api/v1/employees").WithTags("Employees")
            .WithMetadata(new EmployeeEndpointMetadata()).AddEndpointFilter(HandleProblemsAsync);

        group.MapGet("/search", SearchAsync).RequireAuthorization(Policies.EmployeeSearch)
            .WithName("SearchEmployees").WithSummary("Поиск сотрудников")
            .Produces<EmployeeSearchResponse>().ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403).ProducesProblem(503);
        group.MapGet("/{employee_id:guid}", GetAsync).RequireAuthorization(Policies.EmployeeRead)
            .WithName("GetEmployee").WithSummary("Карточка сотрудника")
            .Produces<EmployeeCardResponse>().ProducesValidationProblem().ProducesProblem(401)
            .ProducesProblem(403).ProducesProblem(404).ProducesProblem(503);
        group.MapPost("", CreateAsync).RequireAuthorization(Policies.EmployeeWrite)
            .WithName("CreateEmployee").WithSummary("Создать сотрудника").Produces<EmployeeCardResponse>(201)
            .ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403).ProducesProblem(409).ProducesProblem(503);
        group.MapPatch("/{employee_id:guid}", PatchAsync).RequireAuthorization(Policies.EmployeeWrite)
            .Accepts<UpdateEmployeeRequest>("application/merge-patch+json", "application/json")
            .WithName("UpdateEmployee").WithSummary("Частично обновить сотрудника").Produces<EmployeeCardResponse>()
            .ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403).ProducesProblem(404).ProducesProblem(409).ProducesProblem(503);
        group.MapPost("/{employee_id:guid}/identifiers", AddIdentifierAsync).RequireAuthorization(Policies.EmployeeWrite)
            .WithName("AssignEmployeeIdentifier").WithSummary("Добавить идентификатор сотрудника").Produces<EmployeeCardResponse>()
            .ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403).ProducesProblem(404).ProducesProblem(409).ProducesProblem(503);
        group.MapDelete("/{employee_id:guid}/identifiers/{identifierId:guid}", CloseIdentifierAsync).RequireAuthorization(Policies.EmployeeWrite)
            .WithName("CloseEmployeeIdentifier").WithSummary("Закрыть идентификатор сотрудника").Produces<EmployeeCardResponse>()
            .ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403).ProducesProblem(404).ProducesProblem(503);
        group.MapPost("/{employee_id:guid}/archive", ArchiveAsync).RequireAuthorization(Policies.EmployeeWrite)
            .WithName("ArchiveEmployee").WithSummary("Архивировать сотрудника").Produces<EmployeeCardResponse>()
            .ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403).ProducesProblem(404).ProducesProblem(409).ProducesProblem(503);
        group.MapPost("/{employee_id:guid}/restore", RestoreAsync).RequireAuthorization(Policies.AdminOnly)
            .WithName("RestoreEmployee").WithSummary("Восстановить сотрудника").Produces<EmployeeCardResponse>()
            .ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403).ProducesProblem(404).ProducesProblem(409).ProducesProblem(503);
        group.MapGet("/duplicates", ListDuplicatesAsync).RequireAuthorization(Policies.EmployeeWrite)
            .WithName("ListEmployeeDuplicates").WithSummary("Найти возможные дубли").Produces<EmployeeDuplicateGroupsResponse>()
            .ProducesProblem(401).ProducesProblem(403).ProducesProblem(503);
        group.MapPost("/{employee_id:guid}/mark-duplicate", MarkDuplicateAsync).RequireAuthorization(Policies.AdminOnly)
            .WithName("MarkEmployeeDuplicate").WithSummary("Пометить запись дублем").Produces<EmployeeCardResponse>()
            .ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403).ProducesProblem(404).ProducesProblem(409).ProducesProblem(503);
    }

    private static async Task<IResult> SearchAsync([AsParameters] EmployeeSearchRequest request,
        IEmployeeSearchService employees, IAccessScopeAccessor scopes, TimeProvider time, HttpContext http,
        CancellationToken cancellationToken)
    {
        var scope = await scopes.GetAsync(cancellationToken);
        if (scope is null)
            return Problem(http, 403, "forbidden");
        if (!request.TryValidate(time, out var criteria, out var errors))
            return Validation(http, errors);

        var response = await employees.SearchAsync(criteria!, scope, cancellationToken);
        return response is null
            ? Validation(http, new Dictionary<string, string[]> { ["all"] = ["Выдача без пагинации ограничена 1000 строками."] })
            : TypedResults.Ok(response);
    }

    private static async Task<IResult> GetAsync([FromRoute(Name = "employee_id")] Guid employeeId,
        IEmployeeCardService employees, IAccessScopeAccessor scopes, HttpContext http, CancellationToken cancellationToken)
    {
        var scope = await scopes.GetAsync(cancellationToken);
        if (scope is null)
            return Problem(http, 403, "forbidden");
        var employee = await employees.GetAsync(employeeId, scope, AuthEndpoints.TraceId(http), auditView: true, cancellationToken);
        return employee is null ? Problem(http, 404, "employee-not-found") : TypedResults.Ok(employee);
    }

    private static async Task<IResult> CreateAsync(CreateEmployeeRequest request,
        IEmployeeMutationService employees, IAccessScopeAccessor scopes, TimeProvider time, IOptions<TimeOptions> options,
        HttpContext http, CancellationToken cancellationToken)
    {
        var errors = EmployeeRequestValidation.ValidateCreate(request, LocalDate(time, options));
        if (errors.Count != 0)
            return Validation(http, errors);

        var scope = await GetScopeAsync(scopes, cancellationToken);
        var response = await employees.CreateAsync(request, scope, AuthEndpoints.TraceId(http), cancellationToken);
        return TypedResults.Created($"/api/v1/employees/{response.Id}", response);
    }

    private static async Task<IResult> PatchAsync([FromRoute(Name = "employee_id")] Guid employeeId, [FromBody] JsonElement json,
        IEmployeeMutationService employees, IAccessScopeAccessor scopes, TimeProvider time, IOptions<TimeOptions> options,
        HttpContext http, CancellationToken cancellationToken)
    {
        if (!EmployeeRequestValidation.TryParsePatch(json, LocalDate(time, options), out var patch, out var errors))
            return Validation(http, errors);

        var scope = await GetScopeAsync(scopes, cancellationToken);
        return TypedResults.Ok(await employees.PatchAsync(employeeId, patch!, scope, AuthEndpoints.TraceId(http), cancellationToken));
    }

    private static async Task<IResult> AddIdentifierAsync([FromRoute(Name = "employee_id")] Guid employeeId, EmployeeIdentifierInput input,
        IEmployeeMutationService employees, IAccessScopeAccessor scopes, HttpContext http, CancellationToken cancellationToken)
    {
        var errors = EmployeeRequestValidation.ValidateIdentifier(input);
        if (errors.Count != 0)
            return Validation(http, errors);

        var scope = await GetScopeAsync(scopes, cancellationToken);
        return TypedResults.Ok(await employees.AssignIdentifierAsync(employeeId, input, scope, AuthEndpoints.TraceId(http), cancellationToken));
    }

    private static async Task<IResult> CloseIdentifierAsync([FromRoute(Name = "employee_id")] Guid employeeId, Guid identifierId,
        IEmployeeMutationService employees, IAccessScopeAccessor scopes, HttpContext http, CancellationToken cancellationToken)
    {
        var scope = await GetScopeAsync(scopes, cancellationToken);
        return TypedResults.Ok(await employees.CloseIdentifierAsync(employeeId, identifierId, scope, AuthEndpoints.TraceId(http), cancellationToken));
    }

    private static async Task<IResult> ArchiveAsync([FromRoute(Name = "employee_id")] Guid employeeId, ArchiveEmployeeRequest input,
        IEmployeeMutationService employees, IAccessScopeAccessor scopes, HttpContext http, CancellationToken cancellationToken)
    {
        var errors = EmployeeRequestValidation.ValidateArchive(input);
        if (errors.Count != 0)
            return Validation(http, errors);

        var scope = await GetScopeAsync(scopes, cancellationToken);
        return TypedResults.Ok(await employees.ArchiveAsync(employeeId, input, scope, AuthEndpoints.TraceId(http), cancellationToken));
    }

    private static async Task<IResult> RestoreAsync([FromRoute(Name = "employee_id")] Guid employeeId,
        IEmployeeMutationService employees, IAccessScopeAccessor scopes, HttpContext http, CancellationToken cancellationToken)
    {
        var scope = await GetScopeAsync(scopes, cancellationToken);
        return TypedResults.Ok(await employees.RestoreAsync(employeeId, scope, AuthEndpoints.TraceId(http), cancellationToken));
    }

    private static async Task<IResult> ListDuplicatesAsync(IEmployeeDuplicateService duplicates, IAccessScopeAccessor scopes,
        CancellationToken cancellationToken)
    {
        _ = await GetScopeAsync(scopes, cancellationToken);
        return TypedResults.Ok(await duplicates.ListAsync(cancellationToken));
    }

    private static async Task<IResult> MarkDuplicateAsync([FromRoute(Name = "employee_id")] Guid employeeId, MarkEmployeeDuplicateRequest input,
        IEmployeeMutationService employees, IAccessScopeAccessor scopes, HttpContext http, CancellationToken cancellationToken)
    {
        var errors = EmployeeRequestValidation.ValidateDuplicate(input);
        if (errors.Count != 0)
            return Validation(http, errors);

        var scope = await GetScopeAsync(scopes, cancellationToken);
        return TypedResults.Ok(await employees.MarkDuplicateAsync(employeeId, input.DuplicateOfId!.Value,
            scope, AuthEndpoints.TraceId(http), cancellationToken));
    }

    private static async Task<IAccessScope> GetScopeAsync(IAccessScopeAccessor scopes, CancellationToken cancellationToken) =>
        await scopes.GetAsync(cancellationToken) ?? throw new EmployeeOperationException(403, "forbidden");

    private static DateOnly LocalDate(TimeProvider time, IOptions<TimeOptions> options) =>
        DateOnly.FromDateTime(time.GetUtcNow().ToOffset(TimeSpan.FromMinutes(options.Value.UtcOffsetMinutes)).DateTime);

    private static async ValueTask<object?> HandleProblemsAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        try
        {
            return await next(context);
        }
        catch (EmployeeOperationException exception)
        {
            var http = context.HttpContext;
            if (exception.Extensions is not null &&
                exception.Extensions.TryGetValue("errors", out var value) && value is IDictionary<string, string[]> errors)
                return Validation(http, errors);
            return Problem(http, exception.StatusCode, exception.Code, exception.Extensions);
        }
        catch (DbException exception) when (exception.IsTransient)
        {
            return Problem(context.HttpContext, 503, "directory-unavailable");
        }
    }

    internal static IResult Validation(HttpContext http, IDictionary<string, string[]> errors) =>
        Results.ValidationProblem(errors, extensions: new Dictionary<string, object?> { ["traceId"] = AuthEndpoints.TraceId(http) });

    private static IResult Problem(HttpContext http, int status, string code, IDictionary<string, object?>? data = null)
    {
        var extensions = data is null ? new Dictionary<string, object?>() : new Dictionary<string, object?>(data);
        extensions["traceId"] = AuthEndpoints.TraceId(http);
        return Results.Problem(statusCode: status, title: code, type: "/problems/" + code, extensions: extensions);
    }
}

internal sealed record EmployeeEndpointMetadata;
