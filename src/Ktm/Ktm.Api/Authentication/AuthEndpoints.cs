using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ktm.Identity.Application;
using Ktm.Shared;
using Microsoft.AspNetCore.Mvc;

namespace Ktm.Api.Authentication;

internal static class AuthEndpoints
{
    public static RouteGroupBuilder MapAuthEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/auth").WithTags("auth");
        group.MapPost("/login", LoginAsync).WithName("Login")
            .WithSummary("Войти в КТМ")
            .WithDescription("Проверяет логин и пароль и выдаёт токены доступа и обновления.").AllowAnonymous();
        group.MapPost("/refresh", RefreshAsync).WithName("RefreshTokens")
            .WithSummary("Обновить токены")
            .WithDescription("Принимает токен обновления и выдаёт новую пару токенов для текущей сессии.")
            .AllowAnonymous().Produces<TokenPair>().ProducesProblem(403)
            .WithMetadata(new RequestSizeLimitAttribute(16 * 1024));
        group.MapPost("/logout", LogoutAsync).WithName("Logout")
            .WithSummary("Выйти из КТМ")
            .WithDescription("Завершает сессию по токену обновления.")
            .AllowAnonymous()
            .WithMetadata(new RequestSizeLimitAttribute(16 * 1024));
        group.MapGet("/me", MeAsync).WithName("GetCurrentUser").RequireAuthorization(Policies.PasswordSetup)
            .WithSummary("Получить данные текущего пользователя")
            .WithDescription("Возвращает данные учётной записи, идентификатор связанного сотрудника, основную роль и область доступа.")
            .Produces<MeResponse>().ProducesProblem(401);
        group.MapPost("/change-password", ChangePasswordAsync).WithName("ChangePassword").RequireAuthorization(Policies.PasswordSetup)
            .WithSummary("Изменить свой пароль")
            .WithDescription("Устанавливает новый пароль локальной учётной записи после проверки текущего пароля.")
            .Produces(StatusCodes.Status204NoContent).ProducesValidationProblem().ProducesProblem(401).ProducesProblem(403);
        return group;
    }

    private static async Task<IResult> LoginAsync(LoginRequest request, AuthOrchestrator auth, HttpContext context, CancellationToken cancellationToken)
    {
        var errors = new Dictionary<string, string[]>();
        Validate(request.Login, "login", 200, errors);
        Validate(request.Secret, "secret", 1024, errors);
        if (errors.Count != 0) return ValidationProblem(errors, context);

        var tokens = await auth.LoginAsync(request.Login!, request.Secret!, TraceId(context), cancellationToken);
        return tokens is null ? Unauthorized(context) : Results.Ok(tokens);
    }

    private static async Task<IResult> RefreshAsync(RefreshRequest request, AuthOrchestrator auth, HttpContext context, CancellationToken cancellationToken)
    {
        var errors = new Dictionary<string, string[]>();
        Validate(request.RefreshToken, "refreshToken", null, errors);
        if (errors.Count != 0) return ValidationProblem(errors, context);

        var result = await auth.RefreshAsync(request.RefreshToken!, TraceId(context), cancellationToken);
        if (result.MustChangePassword) return PasswordChangeRequired(context);
        return result.Tokens is null ? Unauthorized(context) : Results.Ok(result.Tokens);
    }

    private static async Task<IResult> LogoutAsync(LogoutRequest request, AuthOrchestrator auth, HttpContext context, CancellationToken cancellationToken)
    {
        var errors = new Dictionary<string, string[]>();
        Validate(request.RefreshToken, "refreshToken", null, errors);
        if (errors.Count != 0) return ValidationProblem(errors, context);

        await auth.LogoutAsync(request.RefreshToken!, TraceId(context), cancellationToken);
        return Results.NoContent();
    }

    private static async Task<IResult> MeAsync(AuthOrchestrator auth, IAccessScopeAccessor scopes,
        HttpContext context, CancellationToken cancellationToken)
    {
        if (!Guid.TryParse(context.User.FindFirst("sub")?.Value, out var userId)) return BearerUnauthorized(context);
        var name = context.User.FindFirst("name")?.Value ?? string.Empty;
        var groups = context.User.FindAll("groups").Select(claim => claim.Value).ToArray();
        var user = await auth.GetCurrentUserAsync(userId, name, groups, cancellationToken);
        if (user is null) return BearerUnauthorized(context);
        var scope = await scopes.GetAsync(cancellationToken);
        var (capabilities, rulesScope) = DescribeRulesAccess(
            user.Role, context.User.FindFirst("role")?.Value, user.MustChangePassword, scope);
        return Results.Ok(new MeResponse(user.Id, user.Login, user.Provider,
            user.Name, user.Groups, user.EmployeeId, user.LastLoginAt, user.Role, DescribeScope(scope),
            user.MustChangePassword, capabilities, rulesScope));
    }

    internal static (IReadOnlyList<string> Capabilities, RulesScopeResponse? Scope) DescribeRulesAccess(
        string? role, string? tokenRole, bool mustChangePassword, IAccessScope? scope)
    {
        if (mustChangePassword || scope is null || role != tokenRole || role != scope.Role)
            return ([], null);

        if (role is IdentityRoles.Admin or IdentityRoles.Executive)
        {
            IReadOnlyList<string> capabilities = role == IdentityRoles.Admin
                ? ["view", "history", "create", "edit", "toggle", "copy"]
                : ["view", "history"];
            return (capabilities, new RulesScopeResponse(["*"], ["*"]));
        }

        if (role == IdentityRoles.Manager && scope.Kind == ScopeKind.Departments && scope.DepartmentIds.Count > 0)
            return (["view", "history"], new RulesScopeResponse(
                scope.DepartmentIds.Select(id => id.ToString()).ToArray(), ["*"]));

        return ([], null);
    }

    private static IReadOnlyDictionary<string, object?>? DescribeScope(IAccessScope? scope) => scope?.Kind switch
    {
        ScopeKind.Self => new Dictionary<string, object?> { ["kind"] = "self", ["employeeId"] = scope.OnlyEmployeeId },
        ScopeKind.Departments => new Dictionary<string, object?>
        {
            ["kind"] = "departments", ["departmentIds"] = scope.DepartmentIds, ["includeDescendants"] = true
        },
        ScopeKind.All => new Dictionary<string, object?> { ["kind"] = "all" },
        _ => null
    };

    private static async Task<IResult> ChangePasswordAsync(ChangePasswordRequest request, ILocalPasswordService passwords,
        HttpContext context, CancellationToken cancellationToken)
    {
        var errors = new Dictionary<string, string[]>();
        Validate(request.CurrentPassword, "currentPassword", LocalAuthOptions.MaxPasswordLength, errors);
        Validate(request.NewPassword, "newPassword", LocalAuthOptions.MaxPasswordLength, errors);
        if (errors.Count != 0) return ValidationProblem(errors, context);

        var versionClaim = context.User.FindFirst("credential_version")?.Value;
        long version = 0;
        if (!Guid.TryParse(context.User.FindFirst("sub")?.Value, out var userId) ||
            (versionClaim is not null && !long.TryParse(versionClaim, NumberStyles.None, CultureInfo.InvariantCulture, out version)))
            return BearerUnauthorized(context);

        var status = await passwords.ChangeAsync(userId, version, request.CurrentPassword!, request.NewPassword!,
            TraceId(context), cancellationToken);
        return status switch
        {
            PasswordChangeStatus.Success => Results.NoContent(),
            PasswordChangeStatus.InvalidNewPassword => ValidationProblem(
                new Dictionary<string, string[]> { ["newPassword"] = ["The password does not meet the local password policy."] }, context),
            PasswordChangeStatus.UnsupportedProvider => Results.Problem(statusCode: StatusCodes.Status403Forbidden,
                title: "Password change is unavailable for this identity provider.",
                extensions: new Dictionary<string, object?> { ["traceId"] = TraceId(context) }),
            _ => BearerUnauthorized(context)
        };
    }

    internal static IResult PasswordChangeRequired(HttpContext context) => Results.Problem(
        statusCode: StatusCodes.Status403Forbidden,
        type: "/problems/password-change-required",
        title: "Password change required",
        extensions: new Dictionary<string, object?> { ["traceId"] = TraceId(context) });

    internal static IResult Unauthorized(HttpContext context) => Results.Problem(
        statusCode: StatusCodes.Status401Unauthorized,
        title: "Unauthorized",
        detail: "Authentication failed.",
        extensions: new Dictionary<string, object?> { ["traceId"] = TraceId(context) });

    internal static IResult BearerUnauthorized(HttpContext context)
    {
        context.Response.Headers.WWWAuthenticate = "Bearer";
        return Unauthorized(context);
    }

    internal static string TraceId(HttpContext context) => Activity.Current?.Id ?? context.TraceIdentifier;

    private static IResult ValidationProblem(Dictionary<string, string[]> errors, HttpContext context) =>
        Results.ValidationProblem(errors, extensions: new Dictionary<string, object?> { ["traceId"] = TraceId(context) });

    private static void Validate(string? value, string field, int? maxLength, Dictionary<string, string[]> errors)
    {
        if (string.IsNullOrWhiteSpace(value)) errors[field] = ["The field is required."];
        else if (maxLength is not null && value.Length > maxLength) errors[field] = [$"The field must be at most {maxLength} characters."];
    }
}

/// <summary>Credentials submitted for authentication.</summary>
internal sealed record LoginRequest(string? Login, string? Secret);

/// <summary>Refresh token submitted to issue a new pair.</summary>
internal sealed record RefreshRequest(string? RefreshToken);

/// <summary>Refresh token identifying the session to end.</summary>
internal sealed record LogoutRequest(string? RefreshToken);

/// <summary>Current and replacement passwords for a local account.</summary>
internal sealed record ChangePasswordRequest(string? CurrentPassword, string? NewPassword);

/// <summary>Current user data from the account and the access token.</summary>
internal sealed record MeResponse(Guid Id, string Login, string Provider, string Name, IReadOnlyList<string> Groups,
    Guid? EmployeeId, [property: JsonConverter(typeof(UtcDateTimeOffsetConverter))] DateTimeOffset? LastLoginAt,
    string? Role, IReadOnlyDictionary<string, object?>? Scope, bool MustChangePassword,
    IReadOnlyList<string> RulesCapabilities, RulesScopeResponse? RulesScope);

/// <summary>Department and job-role scope for access to interpretation rules.</summary>
internal sealed record RulesScopeResponse(IReadOnlyList<string> DepartmentIds, IReadOnlyList<string> RoleIds);

internal sealed class UtcDateTimeOffsetConverter : JsonConverter<DateTimeOffset?>
{
    public override DateTimeOffset? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        reader.TokenType == JsonTokenType.Null ? null : reader.GetDateTimeOffset().ToUniversalTime();

    public override void Write(Utf8JsonWriter writer, DateTimeOffset? value, JsonSerializerOptions options)
    {
        if (value is null) writer.WriteNullValue();
        else writer.WriteStringValue(value.Value.UtcDateTime);
    }
}
