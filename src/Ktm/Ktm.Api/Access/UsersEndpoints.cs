using System.Text.Json.Serialization;
using Ktm.Api.Authentication;
using Ktm.Identity.Application;

namespace Ktm.Api.Access;

internal static class UsersEndpoints
{
    public static void MapUsersEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/users").WithTags("users").RequireAuthorization(Policies.AdminOnly)
            .AddEndpointFilter(AdminEndpoints.HandleErrorsAsync);
        group.ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403);
        group.MapGet("", ListAsync).WithName("ListUsers")
            .WithSummary("Получить список локальных пользователей")
            .WithDescription("Возвращает страницу учётных записей с фильтрами по роли и активности. Параметр `q` ищет по логину и имени.")
            .Produces<LocalUserPageResponse>().WithMetadata(new AdminOperation("user.list", "user"));
        group.MapPost("", CreateAsync).WithName("CreateUser")
            .WithSummary("Создать локального пользователя")
            .WithDescription("Создаёт учётную запись с основной ролью и необязательной связью с карточкой сотрудника. Если пароль опущен, выдаёт временный.")
            .Produces<CreatedLocalUserResponse>(201).ProducesProblem(409)
            .WithMetadata(new AdminOperation("user.create", "user"));
        group.MapPatch("/{id:guid}", UpdateAsync).WithName("UpdateUser")
            .WithSummary("Обновить локального пользователя")
            .WithDescription("Меняет переданные поля учётной записи, включая имя, основную роль, активность и связь с карточкой сотрудника.")
            .Produces<LocalUserResponse>().ProducesProblem(404).ProducesProblem(409)
            .WithMetadata(new AdminOperation("user.update", "user", "id"));
        group.MapPost("/{id:guid}/reset-password", ResetPasswordAsync).WithName("ResetUserPassword")
            .WithSummary("Выдать временный пароль")
            .WithDescription("Сбрасывает пароль локального пользователя и возвращает временный пароль, который потребуется сменить при входе.").Produces<TemporaryPasswordResponse>().ProducesProblem(404)
            .WithMetadata(new AdminOperation("user.reset_password", "user", "id"));
    }

    private static async Task<IResult> ListAsync(string? q, string? role, bool? active, int? page, int? pageSize,
        ILocalUsersAdministration users, HttpContext context, CancellationToken cancellationToken)
    {
        var result = await users.ListLocalUsersAsync(AdminEndpoints.Actor(context), AuthEndpoints.TraceId(context),
            q, role, active, page ?? 1, pageSize ?? 50, cancellationToken);
        return Results.Ok(new LocalUserPageResponse(result.Items.Select(LocalUserResponse.FromUser).ToArray(),
            result.Total, result.Page, result.PageSize));
    }

    private static async Task<IResult> CreateAsync(CreateLocalUserRequest request, ILocalUsersAdministration users,
        HttpContext context, CancellationToken cancellationToken)
    {
        if (request.Login is null || request.Name is null || request.Role is null)
            throw new AccessException(400, "validation_failed");
        var created = await users.CreateLocalUserAsync(AdminEndpoints.Actor(context), AuthEndpoints.TraceId(context),
            new(request.Login, request.Name, request.Role, request.EmployeeId, request.Password), cancellationToken);
        if (created.TemporaryPassword is not null) context.Response.Headers.CacheControl = "no-store";
        var user = LocalUserResponse.FromUser(created.User);
        return Results.Created($"/api/v1/admin/users/{user.Id}", new CreatedLocalUserResponse(user, created.TemporaryPassword));
    }

    private static async Task<IResult> UpdateAsync(Guid id, UpdateLocalUserRequest request,
        ILocalUsersAdministration users, HttpContext context, CancellationToken cancellationToken)
    {
        if ((request.HasName && request.Name is null) || (request.HasRole && request.Role is null) ||
            (request.HasActive && request.Active is null))
            throw new AccessException(400, "validation_failed");
        var user = await users.UpdateLocalUserAsync(AdminEndpoints.Actor(context), AuthEndpoints.TraceId(context), id,
            new(request.Name, request.Role, request.EmployeeId, request.HasEmployeeId, request.Active), cancellationToken);
        return Results.Ok(LocalUserResponse.FromUser(user));
    }

    private static async Task<IResult> ResetPasswordAsync(Guid id, ILocalUsersAdministration users,
        HttpContext context, CancellationToken cancellationToken)
    {
        var password = await users.ResetLocalPasswordAsync(AdminEndpoints.Actor(context), AuthEndpoints.TraceId(context),
            id, cancellationToken);
        context.Response.Headers.CacheControl = "no-store";
        return Results.Ok(new TemporaryPasswordResponse(password));
    }
}

/// <summary>New local account and its optional first password.</summary>
internal sealed record CreateLocalUserRequest(string? Login, string? Name, string? Role, Guid? EmployeeId, string? Password);

/// <summary>Partial account update. A null employee identifier removes the employee link.</summary>
internal sealed record UpdateLocalUserRequest
{
    public string? Name { get; init { field = value; HasName = true; } }
    public string? Role { get; init { field = value; HasRole = true; } }
    public Guid? EmployeeId { get; init { field = value; HasEmployeeId = true; } }
    public bool? Active { get; init { field = value; HasActive = true; } }

    [JsonIgnore] public bool HasName { get; private init; }
    [JsonIgnore] public bool HasRole { get; private init; }
    [JsonIgnore] public bool HasEmployeeId { get; private init; }
    [JsonIgnore] public bool HasActive { get; private init; }
}

/// <summary>Local account details returned by the users API.</summary>
internal record LocalUserResponse(Guid Id, string Login, string Name, string? Role, Guid? EmployeeId,
    bool Active, [property: JsonConverter(typeof(UtcDateTimeOffsetConverter))] DateTimeOffset? LastLoginAt,
    bool MustChangePassword)
{
    internal static LocalUserResponse FromUser(LocalUser user) => new(user.Id, user.Login, user.Name, user.Role,
        user.EmployeeId, user.Active, user.LastLoginAt, user.MustChangePassword);
}

/// <summary>A page of local accounts.</summary>
internal sealed record LocalUserPageResponse(IReadOnlyList<LocalUserResponse> Items, int Total, int Page, int PageSize);

/// <summary>Created account. The temporary password, if issued, is included only in this response.</summary>
internal sealed record CreatedLocalUserResponse : LocalUserResponse
{
    public CreatedLocalUserResponse(LocalUserResponse user, string? temporaryPassword) : base(user) =>
        TemporaryPassword = temporaryPassword;

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? TemporaryPassword { get; }
}

/// <summary>Temporary password returned once by an administrative reset.</summary>
internal sealed record TemporaryPasswordResponse(string TemporaryPassword);
