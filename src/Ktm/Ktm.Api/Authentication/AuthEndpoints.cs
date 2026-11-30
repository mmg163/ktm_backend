using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;
using Ktm.Identity.Application;
using Microsoft.AspNetCore.Mvc;

namespace Ktm.Api.Authentication;

internal static class AuthEndpoints
{
    public static RouteGroupBuilder MapAuthEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/auth").WithTags("auth");
        group.MapPost("/login", LoginAsync).WithName("Login");
        group.MapPost("/refresh", RefreshAsync).WithName("RefreshTokens")
            .WithMetadata(new RequestSizeLimitAttribute(16 * 1024));
        group.MapPost("/logout", LogoutAsync).WithName("Logout")
            .WithMetadata(new RequestSizeLimitAttribute(16 * 1024));
        group.MapGet("/me", MeAsync).WithName("GetCurrentUser").RequireAuthorization();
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

        var tokens = await auth.RefreshAsync(request.RefreshToken!, TraceId(context), cancellationToken);
        return tokens is null ? Unauthorized(context) : Results.Ok(tokens);
    }

    private static async Task<IResult> LogoutAsync(LogoutRequest request, AuthOrchestrator auth, HttpContext context, CancellationToken cancellationToken)
    {
        var errors = new Dictionary<string, string[]>();
        Validate(request.RefreshToken, "refreshToken", null, errors);
        if (errors.Count != 0) return ValidationProblem(errors, context);

        await auth.LogoutAsync(request.RefreshToken!, TraceId(context), cancellationToken);
        return Results.NoContent();
    }

    private static async Task<IResult> MeAsync(AuthOrchestrator auth, HttpContext context, CancellationToken cancellationToken)
    {
        if (!Guid.TryParse(context.User.FindFirst("sub")?.Value, out var userId)) return BearerUnauthorized(context);
        var name = context.User.FindFirst("name")?.Value ?? string.Empty;
        var groups = context.User.FindAll("groups").Select(claim => claim.Value).ToArray();
        var user = await auth.GetCurrentUserAsync(userId, name, groups, cancellationToken);
        return user is null ? BearerUnauthorized(context) : Results.Ok(new MeResponse(user.Id, user.Login, user.Provider,
            user.Name, user.Groups, user.EmployeeId, user.LastLoginAt));
    }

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

/// <summary>Current user data from the account and the access token.</summary>
internal sealed record MeResponse(Guid Id, string Login, string Provider, string Name, IReadOnlyList<string> Groups,
    Guid? EmployeeId, [property: JsonConverter(typeof(UtcDateTimeOffsetConverter))] DateTimeOffset? LastLoginAt);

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
