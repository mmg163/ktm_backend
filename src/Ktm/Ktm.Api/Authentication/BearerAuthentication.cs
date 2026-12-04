using Ktm.Identity.Infrastructure;
using Ktm.Identity.Application;
using Ktm.Api.Access;
using Ktm.Shared;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Authorization;
using static Ktm.Identity.Application.IdentityRoles;

namespace Ktm.Api.Authentication;

internal static class BearerAuthentication
{
    private static readonly object SessionKey = new();

    internal static IdentitySessionState? GetSession(HttpContext context) => context.Items[SessionKey] as IdentitySessionState;

    public static IServiceCollection AddKtmBearerAuthentication(this IServiceCollection services)
    {
        services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme).AddJwtBearer();
        services.AddHttpContextAccessor();
        services.AddIdentitySessionReader();
        services.AddScoped<IAccessScopeAccessor, RequestAccessScope>();
        services.AddAuthorization(options =>
        {
            var applicationAccess = new AuthorizationPolicyBuilder().RequireAuthenticatedUser()
                .RequireAssertion(context => context.Resource is HttpContext http &&
                    GetSession(http) is { MustChangePassword: false })
                .Build();
            options.DefaultPolicy = applicationAccess;
            options.FallbackPolicy = applicationAccess;
            options.AddPolicy(Policies.PasswordSetup, new AuthorizationPolicyBuilder().RequireAuthenticatedUser().Build());

            var all = new[] { Employee, Hr, Manager, Executive, Admin };
            AddRolePolicy(Policies.AnyUser, all);
            AddRolePolicy(Policies.EmployeeRead, all);
            AddRolePolicy(Policies.EmployeeSearch, Hr, Manager, Executive, Admin);
            AddRolePolicy(Policies.EmployeeWrite, Hr, Admin);
            AddRolePolicy(Policies.OrgRead, Hr, Manager, Executive, Admin);
            AddRolePolicy(Policies.OperationsRead, Manager, Executive, Admin);
            AddRolePolicy(Policies.EventsRead, Hr, Manager, Admin);
            AddRolePolicy(Policies.IncidentRead, all);
            AddRolePolicy(Policies.IncidentDispute, Employee);
            AddRolePolicy(Policies.IncidentMessage, Employee, Manager);
            AddRolePolicy(Policies.IncidentRespond, Manager);
            AddRolePolicy(Policies.RulesRead, Manager, Executive, Admin);
            AddRolePolicy(Policies.RulesWrite, Admin);
            AddRolePolicy(Policies.ReportsRead, Hr, Executive, Admin);
            AddRolePolicy(Policies.AdminOnly, Admin);
            AddRolePolicy(Policies.WorkplaceZonesRead, Hr, Admin);
            AddRolePolicy(Policies.BindingRead, Hr, Admin);

            void AddRolePolicy(string name, params string[] roles) =>
                options.AddPolicy(name, policy => policy.Combine(applicationAccess)
                    .RequireAssertion(context => context.Resource is HttpContext http &&
                        GetSession(http)?.Role is { } role &&
                        roles.Contains(role, StringComparer.Ordinal) &&
                        context.User.FindFirst("role")?.Value == role));
        });
        services.AddOptions<JwtBearerOptions>(JwtBearerDefaults.AuthenticationScheme)
            .Configure<IdentityTokenSettings>((options, settings) =>
            {
                options.MapInboundClaims = false;
                options.TokenValidationParameters = IdentityBearerValidation.CreateParameters(settings);
                options.Events = new JwtBearerEvents
                {
                    OnTokenValidated = async context =>
                    {
                        if (!IdentityBearerValidation.TryReadSession(context.Principal, out var userId, out var version))
                        {
                            context.Fail("Invalid session.");
                            return;
                        }

                        var sessions = context.HttpContext.RequestServices.GetRequiredService<IIdentitySessionReader>();
                        var session = await sessions.FindAsync(userId, context.HttpContext.RequestAborted);
                        if (session is not { Active: true } || session.CredentialVersion != version)
                        {
                            context.Fail("Invalid session.");
                            return;
                        }
                        context.HttpContext.Items[SessionKey] = session;
                    },
                    OnChallenge = async context =>
                    {
                        context.HandleResponse();
                        if (context.HttpContext.GetEndpoint()?.Metadata.GetMetadata<AdminOperation>() is not null)
                        {
                            context.Response.Headers.WWWAuthenticate = "Bearer";
                            await Results.Problem(statusCode: StatusCodes.Status401Unauthorized, title: "Unauthorized",
                                extensions: new Dictionary<string, object?>
                                {
                                    ["code"] = "unauthorized",
                                    ["traceId"] = AuthEndpoints.TraceId(context.HttpContext)
                                }).ExecuteAsync(context.HttpContext);
                        }
                        else
                        {
                            await AuthEndpoints.BearerUnauthorized(context.HttpContext).ExecuteAsync(context.HttpContext);
                        }
                    },
                    OnForbidden = context =>
                    {
                        var http = context.HttpContext;
                        var problem = GetSession(http) is { MustChangePassword: true }
                            ? AuthEndpoints.PasswordChangeRequired(http)
                            : Results.Problem(statusCode: StatusCodes.Status403Forbidden, title: "Forbidden",
                                extensions: new Dictionary<string, object?> { ["traceId"] = AuthEndpoints.TraceId(http) });
                        return problem.ExecuteAsync(http);
                    }
                };
            });
        return services;
    }
}
