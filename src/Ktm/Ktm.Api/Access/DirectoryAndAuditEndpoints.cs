using System.Text.Json;
using Ktm.Api.Authentication;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Api.Access;

internal static class DirectoryAndAuditEndpoints
{
    public static void MapDirectoryAndAuditEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapGet("/api/v1/directory/employees", ListEmployeesAsync)
            .WithName("ListDirectoryEmployees")
            .WithSummary("Получить справочник сотрудников")
            .WithDescription("Возвращает страницу сотрудников из подразделений в пределах назначенной области доступа.").WithTags("directory").WithMetadata(new AdminOperation("directory.employee.list", "employeeDirectory")).RequireAuthorization()
            .Produces<DirectoryEmployeePage>().ProducesProblem(400).ProducesProblem(401)
            .ProducesProblem(403).ProducesProblem(503);
        app.MapGet("/api/v1/admin/audit", ListAuditAsync)
            .WithName("ListAdminAudit")
            .WithSummary("Получить журнал административных действий")
            .WithDescription("Возвращает страницу записей аудита. Поддерживает фильтры по ID события и идентификатору запроса `traceId`.").WithTags("admin-audit").WithMetadata(new AdminOperation("audit.list", "auditJournal")).RequireAuthorization()
            .Produces<AuditPage>().ProducesProblem(400).ProducesProblem(401)
            .ProducesProblem(403).ProducesProblem(503);
    }

    private static async Task<IResult> ListEmployeesAsync(string? page, string? pageSize, HttpContext context,
        DirectoryDbContext directory, IdentityDbContext identity, IEffectiveAccessReader access,
        TimeProvider time, ILoggerFactory loggerFactory, CancellationToken cancellationToken)
    {
        const string action = "directory.employee.list";
        const string target = "employeeDirectory";
        if (!Guid.TryParse(context.User.FindFirst("sub")?.Value, out var actor)) return AuthEndpoints.BearerUnauthorized(context);
        if (!TryPage(page, pageSize, out var actualPage, out var actualSize))
        {
            await AuditRejectionAsync(identity, time, actor, action, target, "validation_failed", context, loggerFactory, cancellationToken);
            return Problem(context, 400, "validation_failed");
        }
        var grants = (await access.GetGrantsAsync(actor, cancellationToken))
            .Where(item => item.PermissionCode == "directory.employees.read").ToArray();
        if (grants.Length == 0)
        {
            await AuditRejectionAsync(identity, time, actor, action, target, "forbidden", context, loggerFactory, cancellationToken);
            return Problem(context, 403, "forbidden");
        }

        var global = grants.Any(item => item.ScopeKind == "global");
        var roots = grants.Where(item => item.ScopeKind == "department" && item.ScopeId.HasValue)
            .Select(item => item.ScopeId!.Value).Distinct().ToArray();
        var query = global
            ? directory.Database.SqlQuery<DirectoryEmployeeResponse>($"""
                SELECT id AS "Id", display_name AS "DisplayName", department_id AS "DepartmentId"
                FROM ktm.employees WHERE department_id IS NOT NULL
                """)
            : directory.Database.SqlQuery<DirectoryEmployeeResponse>($"""
                WITH RECURSIVE permitted(id) AS (
                    SELECT id FROM ktm.departments WHERE id = ANY({roots})
                    UNION
                    SELECT d.id FROM ktm.departments d JOIN permitted p ON d.parent_id = p.id
                )
                SELECT e.id AS "Id", e.display_name AS "DisplayName", e.department_id AS "DepartmentId"
                FROM ktm.employees e JOIN permitted p ON p.id = e.department_id
                """);
        var employees = await query.OrderBy(item => item.Id)
            .Skip((actualPage - 1) * actualSize).Take(actualSize)
            .ToListAsync(cancellationToken);
        if (!await AuditSuccessAsync(identity, time, actor, action, target, context, loggerFactory, cancellationToken))
            return Problem(context, 503, "audit_unavailable");
        return Results.Ok(new DirectoryEmployeePage(employees, actualPage, actualSize));
    }

    private static async Task<IResult> ListAuditAsync(string? page, string? pageSize, string? eventId, string? traceId,
        HttpContext context, IdentityDbContext identity, IEffectiveAccessReader access, TimeProvider time,
        ILoggerFactory loggerFactory, CancellationToken cancellationToken)
    {
        const string action = "audit.list";
        const string target = "auditJournal";
        if (!Guid.TryParse(context.User.FindFirst("sub")?.Value, out var actor)) return AuthEndpoints.BearerUnauthorized(context);
        if (!TryPage(page, pageSize, out var actualPage, out var actualSize) ||
            (eventId is not null && !Guid.TryParse(eventId, out _)) ||
            (traceId is not null && (string.IsNullOrWhiteSpace(traceId) || traceId.Length > 128)))
            {
            await AuditRejectionAsync(identity, time, actor, action, target, "validation_failed", context, loggerFactory, cancellationToken);
            return Problem(context, 400, "validation_failed");
        }
        var grants = await access.GetGrantsAsync(actor, cancellationToken);
        if (!grants.Any(item => item.PermissionCode == "identity.audit.read" && item.ScopeKind == "global"))
        {
            await AuditRejectionAsync(identity, time, actor, action, target, "forbidden", context, loggerFactory, cancellationToken);
            return Problem(context, 403, "forbidden");
        }

        var query = identity.Set<AuditEventEntity>().AsNoTracking();
        if (eventId is not null)
        {
            var requestedEventId = Guid.Parse(eventId);
            query = query.Where(item => item.EventId == requestedEventId);
        }
        if (traceId is not null) query = query.Where(item => item.TraceId == traceId);
        var events = await query.OrderByDescending(item => item.OccurredAt).ThenByDescending(item => item.EventId)
            .Skip((actualPage - 1) * actualSize).Take(actualSize).ToListAsync(cancellationToken);
        var items = events.Select(item => new AuditEventResponse(item.EventId,
            DateTime.SpecifyKind(item.OccurredAt, DateTimeKind.Utc), item.ActorKind, item.ActorId,
            item.Action, item.TargetType, item.TargetId, item.Outcome, item.TraceId, item.ReasonCode,
            ParseSnapshot(item.Before), ParseSnapshot(item.After))).ToArray();
        if (!await AuditSuccessAsync(identity, time, actor, action, target, context, loggerFactory, cancellationToken))
            return Problem(context, 503, "audit_unavailable");
        return Results.Ok(new AuditPage(items, actualPage, actualSize));
    }

    private static JsonElement? ParseSnapshot(string? value) => value is null ? null : JsonSerializer.Deserialize<JsonElement>(value);

    private static bool TryPage(string? page, string? size, out int actualPage, out int actualSize)
    {
        actualPage = 1;
        actualSize = 50;
        return (page is null || int.TryParse(page, out actualPage)) &&
            (size is null || int.TryParse(size, out actualSize)) &&
            actualPage >= 1 && actualSize is >= 1 and <= 100 &&
            (long)(actualPage - 1) * actualSize <= int.MaxValue;
    }

    private static IResult Problem(HttpContext context, int status, string code)
    {
        var extensions = new Dictionary<string, object?> { ["code"] = code, ["traceId"] = AuthEndpoints.TraceId(context) };
        return status == StatusCodes.Status400BadRequest
            ? Results.ValidationProblem(new Dictionary<string, string[]>(), extensions: extensions)
            : Results.Problem(statusCode: status, extensions: extensions);
    }

    private static async Task<bool> AuditSuccessAsync(IdentityDbContext db, TimeProvider time, Guid actor,
        string action, string target, HttpContext context, ILoggerFactory loggerFactory, CancellationToken cancellationToken)
    {
        var auditEvent = AuditWriter.Create(time, actor, action, target, null,
            AuthEndpoints.TraceId(context), "succeeded");
        try
        {
            await AuditWriter.AppendAsync(db, auditEvent, cancellationToken);
            return true;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            loggerFactory.CreateLogger("DirectoryAndAuditEndpoints").LogError(exception, "Failed to record audit event for {Action}", action);
            return false;
        }
    }

    private static async Task AuditRejectionAsync(IdentityDbContext db, TimeProvider time, Guid actor,
        string action, string target, string reasonCode, HttpContext context, ILoggerFactory loggerFactory, CancellationToken cancellationToken)
    {
        context.Items["AdminAuditFailureRecorded"] = true;
        try
        {
            await AuditWriter.RecordFailureAsync(db, time, actor, action, target, null,
                AuthEndpoints.TraceId(context), reasonCode, cancellationToken);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            loggerFactory.CreateLogger("DirectoryAndAuditEndpoints").LogError(exception, "Failed to record rejected operation {Action}", action);
        }
    }
}

/// <summary>Employee visible to the caller.</summary>
internal sealed record DirectoryEmployeeResponse(Guid Id, string DisplayName, Guid DepartmentId);
/// <summary>A page of employees.</summary>
internal sealed record DirectoryEmployeePage(IReadOnlyList<DirectoryEmployeeResponse> Items, int Page, int PageSize);
/// <summary>An administrative audit event without secrets.</summary>
internal sealed record AuditEventResponse(Guid EventId, DateTime OccurredAt, string? ActorKind, string? ActorId,
    string Action, string TargetType, string? TargetId, string Outcome, string TraceId, string? ReasonCode,
    JsonElement? Before, JsonElement? After);
/// <summary>A page of audit events.</summary>
internal sealed record AuditPage(IReadOnlyList<AuditEventResponse> Items, int Page, int PageSize);
