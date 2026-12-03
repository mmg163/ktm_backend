using System.Text.Json.Serialization;
using Ktm.Api.Authentication;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;

namespace Ktm.Api.Access;

internal sealed record AdminOperation(string Action, string TargetType, string? RouteKey = null);

internal static class AdminEndpoints
{
    public static void MapAdminEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/admin").WithTags("administration").RequireAuthorization()
            .AddEndpointFilter(HandleErrorsAsync);
        group.ProducesProblem(400).ProducesProblem(401).ProducesProblem(403).ProducesProblem(404)
            .ProducesProblem(409).ProducesProblem(503);

        group.MapGet("/users", async (int? page, int? pageSize, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            var (actualPage, actualSize) = Pagination(page, pageSize);
            return Results.Ok(await service.ListUsersAsync(Actor(http), Trace(http), actualPage, actualSize, ct));
        })
            .WithName("ListAdminUsers")
            .WithSummary("Получить список учётных записей")
            .WithDescription("Возвращает страницу учётных записей с их статусами и назначениями ролей.").Produces<AdminPage<AdminUser>>().WithMetadata(new AdminOperation("user.list", "user"));
        group.MapGet("/users/{userId:guid}", async (Guid userId, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
            Results.Ok(await service.GetUserAsync(Actor(http), Trace(http), userId, ct)))
            .WithName("GetAdminUser")
            .WithSummary("Получить учётную запись по ID")
            .WithDescription("Возвращает данные учётной записи, её назначения ролей и связь с карточкой сотрудника.").Produces<AdminUser>().WithMetadata(new AdminOperation("user.get", "user", "userId"));
        group.MapPost("/users", async (CreateUserRequest request, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            ValidateText(request.Login, 200); ValidateText(request.DisplayName, 200); ValidateText(request.Password, 1024);
            if (request.Provider is not null and not "local") throw new AccessException(400, "validation_failed");
            var user = await service.CreateUserAsync(Actor(http), Trace(http), request, ct);
            return Results.Created($"/api/v1/admin/users/{user.Id}", user);
        }).WithName("CreateAdminUser")
            .WithSummary("Создать локальную учётную запись")
            .WithDescription("Создаёт учётную запись с указанными логином, отображаемым именем и паролем.").Produces<AdminUser>(201).WithMetadata(new AdminOperation("user.create", "user"));
        group.MapPut("/users/{userId:guid}/status", async (Guid userId, DeactivateRequest request, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            if (request.Active is not false) throw new AccessException(400, "validation_failed");
            return Results.Ok(await service.DeactivateUserAsync(Actor(http), Trace(http), userId, ct));
        }).WithName("DeactivateAdminUser")
            .WithSummary("Деактивировать учётную запись")
            .WithDescription("Принимает `active: false`, отключает учётную запись и отзывает её сессии.").Produces<AdminUser>().WithMetadata(new AdminOperation("user.deactivate", "user", "userId"));
        group.MapPut("/users/{userId:guid}/role-assignments", async (Guid userId, ReplaceAssignmentsRequest request, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            if (request.Assignments is null || request.Assignments.Any(x => x is null || x.Scope is null || x.RoleId == Guid.Empty ||
                    (x.Scope.Kind == "global" ? x.Scope.Id is not null : x.Scope.Kind != "department" || x.Scope.Id is null || x.Scope.Id == Guid.Empty)) ||
                request.Assignments.Distinct().Count() != request.Assignments.Count)
                throw new AccessException(400, "validation_failed");
            return Results.Ok(await service.ReplaceAssignmentsAsync(Actor(http), Trace(http), userId, request.Assignments, ct));
        }).WithName("ReplaceAdminUserAssignments")
            .WithSummary("Заменить назначения ролей пользователя")
            .WithDescription("Заменяет весь набор назначений. Для каждого назначения укажите ID роли и глобальную область либо ID подразделения.").Produces<AdminUser>().WithMetadata(new AdminOperation("user.assignments.replace", "user", "userId"));
        group.MapPut("/users/{userId:guid}/employee", async (Guid userId, SetEmployeeRequest request, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
            Results.Ok(await service.SetEmployeeAsync(Actor(http), Trace(http), userId, request.EmployeeId, ct)))
            .WithName("SetAdminUserEmployee")
            .WithSummary("Связать учётную запись с сотрудником")
            .WithDescription("Устанавливает связь с карточкой по `employeeId`. Значение `null` снимает связь.").Produces<AdminUser>().WithMetadata(new AdminOperation("user.employee.set", "user", "userId"));
        group.MapPost("/users/{userId:guid}/password-reset", async (Guid userId, ResetPasswordRequest request, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            ValidateText(request.NewPassword, 1024);
            await service.ResetPasswordAsync(Actor(http), Trace(http), userId, request.NewPassword!, ct);
            return Results.NoContent();
        }).WithName("ResetAdminUserPassword")
            .WithSummary("Сбросить пароль учётной записи")
            .WithDescription("Устанавливает указанный новый пароль локальной учётной записи и отзывает её сессии.").Produces(204).WithMetadata(new AdminOperation("user.password.reset", "user", "userId"));

        group.MapGet("/roles", async (int? page, int? pageSize, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            var (actualPage, actualSize) = Pagination(page, pageSize);
            return Results.Ok(await service.ListRolesAsync(Actor(http), Trace(http), actualPage, actualSize, ct));
        })
            .WithName("ListAdminRoles")
            .WithSummary("Получить список ролей доступа")
            .WithDescription("Возвращает страницу ролей с их статусами и разрешениями.").Produces<AdminPage<AdminRole>>().WithMetadata(new AdminOperation("role.list", "role"));
        group.MapGet("/roles/{roleId:guid}", async (Guid roleId, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
            Results.Ok(await service.GetRoleAsync(Actor(http), Trace(http), roleId, ct)))
            .WithName("GetAdminRole")
            .WithSummary("Получить роль доступа по ID")
            .WithDescription("Возвращает сведения о роли и список её разрешений.").Produces<AdminRole>().WithMetadata(new AdminOperation("role.get", "role", "roleId"));
        group.MapPost("/roles", async (CreateRoleRequest request, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            ValidateCode(request.Code, false); ValidateText(request.DisplayName, 200); ValidateCodes(request.PermissionCodes);
            var role = await service.CreateRoleAsync(Actor(http), Trace(http), request, ct);
            return Results.Created($"/api/v1/admin/roles/{role.Id}", role);
        }).WithName("CreateAdminRole")
            .WithSummary("Создать роль доступа")
            .WithDescription("Создаёт роль с уникальным кодом, отображаемым именем и выбранными разрешениями.").Produces<AdminRole>(201).WithMetadata(new AdminOperation("role.create", "role"));
        group.MapPut("/roles/{roleId:guid}/status", async (Guid roleId, DeactivateRequest request, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            if (request.Active is not false) throw new AccessException(400, "validation_failed");
            return Results.Ok(await service.DeactivateRoleAsync(Actor(http), Trace(http), roleId, ct));
        }).WithName("DeactivateAdminRole")
            .WithSummary("Деактивировать роль доступа")
            .WithDescription("Переводит роль в неактивное состояние по запросу с `active: false`.").Produces<AdminRole>().WithMetadata(new AdminOperation("role.deactivate", "role", "roleId"));
        group.MapPut("/roles/{roleId:guid}/permissions", async (Guid roleId, ReplacePermissionsRequest request, IAccessAdministration service, HttpContext http, CancellationToken ct) =>
        {
            ValidateCodes(request.PermissionCodes);
            return Results.Ok(await service.ReplacePermissionsAsync(Actor(http), Trace(http), roleId, request.PermissionCodes!, ct));
        }).WithName("ReplaceAdminRolePermissions")
            .WithSummary("Заменить разрешения роли")
            .WithDescription("Заменяет весь набор разрешений роли кодами из каталога разрешений.").Produces<AdminRole>().WithMetadata(new AdminOperation("role.permissions.replace", "role", "roleId"));
        group.MapGet("/permissions", async (IAccessAdministration service, HttpContext http, CancellationToken ct) =>
            Results.Ok(new PermissionCatalog(await service.ListPermissionsAsync(Actor(http), Trace(http), ct))))
            .WithName("ListAdminPermissions")
            .WithSummary("Получить каталог разрешений")
            .WithDescription("Возвращает разрешения, которые можно включить в роли доступа.").Produces<PermissionCatalog>().WithMetadata(new AdminOperation("permission.list", "permissionCatalog"));
    }

    internal static async ValueTask<object?> HandleErrorsAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        try { return await next(context); }
        catch (AccessException error)
        {
            var http = context.HttpContext;
            var code = error.Status == 400 ? "validation_failed" : error.Code;
            await RecordFailureAsync(http, code);
            var extensions = new Dictionary<string, object?> { ["code"] = code, ["traceId"] = Trace(http) };
            if (error.Status == 400) return Results.ValidationProblem(new Dictionary<string, string[]>(), extensions: extensions);
            if (error.ConflictingRoles is not null) extensions["conflictingRoles"] = error.ConflictingRoles;
            return Results.Problem(statusCode: error.Status, title: error.Code, extensions: extensions);
        }
    }

    internal static async Task RecordFailureAsync(HttpContext http, string reason)
    {
        var operation = http.GetEndpoint()?.Metadata.GetMetadata<AdminOperation>();
        if (operation is null) return;
        http.Items["AdminAuditFailureRecorded"] = true;
        try
        {
            using var scope = http.RequestServices.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
            var time = scope.ServiceProvider.GetRequiredService<TimeProvider>();
            Guid? actor = Guid.TryParse(http.User.FindFirst("sub")?.Value, out var id) ? id : null;
            var target = operation.RouteKey is null ? null : http.Request.RouteValues[operation.RouteKey]?.ToString();
            await AuditWriter.RecordFailureAsync(db, time, actor, operation.Action, operation.TargetType, target, Trace(http), reason, http.RequestAborted);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            http.RequestServices.GetRequiredService<ILoggerFactory>().CreateLogger("AdminAudit")
                .LogError(error, "Failed to record rejected administrative request {TraceId}", Trace(http));
        }
    }

    internal static Guid Actor(HttpContext context) => Guid.TryParse(context.User.FindFirst("sub")?.Value, out var id)
        ? id : throw new AccessException(401, "unauthorized");
    private static string Trace(HttpContext context) => AuthEndpoints.TraceId(context);
    private static (int Page, int Size) Pagination(int? page, int? size)
    {
        var actualPage = page ?? 1;
        var actualSize = size ?? 50;
        if (actualPage < 1 || actualSize is < 1 or > 100 || (long)(actualPage - 1) * actualSize > int.MaxValue)
            throw new AccessException(400, "validation_failed");
        return (actualPage, actualSize);
    }
    private static void ValidateText(string? value, int maximum)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > maximum) throw new AccessException(400, "validation_failed");
    }
    private static void ValidateCode(string? value, bool permission)
    {
        ValidateText(value, 64);
        if (value![0] is < 'a' or > 'z' || value.Any(c => !(c is >= 'a' and <= 'z' or >= '0' and <= '9' or '-' || permission && c is '.' or '_')))
            throw new AccessException(400, "validation_failed");
    }
    private static void ValidateCodes(IReadOnlyList<string>? codes)
    {
        if (codes is null || codes.Distinct(StringComparer.Ordinal).Count() != codes.Count) throw new AccessException(400, "validation_failed");
        foreach (var code in codes) ValidateCode(code, true);
    }
}

internal sealed record DeactivateRequest(bool? Active);
internal sealed record ReplaceAssignmentsRequest(IReadOnlyList<RoleAssignment>? Assignments);
internal sealed record SetEmployeeRequest([property: JsonRequired] Guid? EmployeeId);
internal sealed record ResetPasswordRequest(string? NewPassword);
internal sealed record ReplacePermissionsRequest(IReadOnlyList<string>? PermissionCodes);
internal sealed record PermissionCatalog(IReadOnlyList<PermissionItem> Items);
