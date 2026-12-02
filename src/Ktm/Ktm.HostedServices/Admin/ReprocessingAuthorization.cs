using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Authorization;
using Npgsql;

namespace Ktm.HostedServices.Admin;

public static class ReprocessingAuthorization
{
    public const string AdminPolicy = "ReprocessingAdmin";
    private static readonly object SessionKey = new();

    public static IServiceCollection AddReprocessingAuthorization(this IServiceCollection services, IConfiguration configuration)
    {
        if (configuration.GetSection("Identity:Tokens").Exists())
        {
            services.AddIdentityTokenValidationSettings(configuration);
        }

        services.AddAuthentication().AddJwtBearer();
        services.AddAuthorizationBuilder().AddPolicy(AdminPolicy, policy => policy
            .AddAuthenticationSchemes(JwtBearerDefaults.AuthenticationScheme)
            .RequireAuthenticatedUser()
            .RequireAssertion(context =>
                context.Resource is HttpContext http &&
                http.Items[SessionKey] is IdentitySessionState { Role: IdentityRoles.Admin, MustChangePassword: false } &&
                context.User.FindFirst("role")?.Value == IdentityRoles.Admin));

        services.AddOptions<JwtBearerOptions>(JwtBearerDefaults.AuthenticationScheme)
            .Configure<IServiceProvider>((options, provider) =>
            {
                var settings = provider.GetService<IdentityTokenSettings>();
                options.MapInboundClaims = false;
                if (settings is not null)
                {
                    options.TokenValidationParameters = IdentityBearerValidation.CreateParameters(settings);
                }

                options.Events = new JwtBearerEvents
                {
                    OnMessageReceived = context =>
                    {
                        if (settings is null)
                        {
                            context.NoResult();
                        }
                        return Task.CompletedTask;
                    },
                    OnTokenValidated = ValidateSessionAsync,
                    OnChallenge = context =>
                    {
                        context.HandleResponse();
                        context.Response.Headers.WWWAuthenticate = "Bearer";
                        return WriteProblemAsync(context.HttpContext, StatusCodes.Status401Unauthorized, "Unauthorized");
                    },
                    OnForbidden = context =>
                    {
                        var http = context.HttpContext;
                        return http.Items[SessionKey] is IdentitySessionState { MustChangePassword: true }
                            ? WriteProblemAsync(http, StatusCodes.Status403Forbidden, "Password change required",
                                "/problems/password-change-required")
                            : WriteProblemAsync(http, StatusCodes.Status403Forbidden, "Forbidden");
                    }
                };
            });
        return services;
    }

    private static async Task ValidateSessionAsync(TokenValidatedContext context)
    {
        var http = context.HttpContext;
        if (http.GetEndpoint()?.Metadata.GetOrderedMetadata<IAuthorizeData>()
            .Any(metadata => metadata.Policy == AdminPolicy) != true)
        {
            return;
        }

        if (!IdentityBearerValidation.TryReadSession(context.Principal, out var userId, out var version))
        {
            context.Fail("Invalid session.");
            return;
        }

        IdentitySessionState? session;
        try
        {
            var sessions = http.RequestServices.GetRequiredService<IIdentitySessionReader>();
            session = await sessions.FindAsync(userId, http.RequestAborted);
        }
        catch (Exception exception) when (exception is NpgsqlException or TimeoutException)
        {
            var logger = http.RequestServices.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(ReprocessingAuthorization));
            logger.LogWarning("Reprocessing identity lookup failed: {ErrorType}", exception.GetType().Name);
            context.Fail("Invalid session.");
            return;
        }

        if (session is not { Active: true } || session.CredentialVersion != version)
        {
            context.Fail("Invalid session.");
            return;
        }

        http.Items[SessionKey] = session;
    }

    private static Task WriteProblemAsync(HttpContext http, int status, string title, string? type = null) =>
        Results.Problem(statusCode: status, title: title, type: type,
            extensions: new Dictionary<string, object?> { ["traceId"] = http.TraceIdentifier }).ExecuteAsync(http);
}
