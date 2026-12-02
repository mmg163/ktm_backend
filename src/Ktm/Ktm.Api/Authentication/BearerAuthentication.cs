using Ktm.Identity.Infrastructure;
using Ktm.Identity.Application;
using Ktm.Api.Access;
using System.Globalization;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;

namespace Ktm.Api.Authentication;

internal static class BearerAuthentication
{
    public static IServiceCollection AddKtmBearerAuthentication(this IServiceCollection services)
    {
        services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme).AddJwtBearer();
        services.AddAuthorization();
        services.AddOptions<JwtBearerOptions>(JwtBearerDefaults.AuthenticationScheme)
            .Configure<IdentityTokenSettings>((options, settings) =>
            {
                var keys = settings.SigningKeys.Select(key => new SymmetricSecurityKey(key.Key) { KeyId = key.Kid }).ToArray();
                options.MapInboundClaims = false;
                options.TokenValidationParameters = new TokenValidationParameters
                {
                    ValidateIssuer = true,
                    ValidIssuer = settings.Issuer,
                    ValidateAudience = true,
                    ValidAudience = settings.Audience,
                    ValidateLifetime = true,
                    RequireExpirationTime = true,
                    ValidateIssuerSigningKey = true,
                    RequireSignedTokens = true,
                    ValidAlgorithms = [SecurityAlgorithms.HmacSha256],
                    TryAllIssuerSigningKeys = false,
                    IssuerSigningKeyResolver = (_, _, kid, _) => keys.Where(key => key.KeyId == kid),
                    ClockSkew = TimeSpan.FromSeconds(30)
                };
                options.Events = new JwtBearerEvents
                {
                    OnTokenValidated = async context =>
                    {
                        var subject = context.Principal?.FindFirst("sub")?.Value;
                        var versionClaim = context.Principal?.FindFirst("credential_version")?.Value;
                        long version = 0;
                        if (!Guid.TryParse(subject, out var userId) ||
                            (versionClaim is not null &&
                             (!long.TryParse(versionClaim, NumberStyles.None, CultureInfo.InvariantCulture, out version) || version < 0)))
                        {
                            context.Fail("Invalid session.");
                            return;
                        }

                        var users = context.HttpContext.RequestServices.GetRequiredService<IUserStore>();
                        var user = await users.FindByIdAsync(userId, context.HttpContext.RequestAborted);
                        if (user is not { Active: true } || user.CredentialVersion != version)
                        {
                            context.Fail("Invalid session.");
                        }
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
                    }
                };
            });
        return services;
    }
}
