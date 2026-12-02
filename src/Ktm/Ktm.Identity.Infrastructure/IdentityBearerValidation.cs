using System.Globalization;
using System.Security.Claims;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.IdentityModel.Tokens;

namespace Ktm.Identity.Infrastructure;

public static class IdentityBearerValidation
{
    public static IServiceCollection AddIdentityTokenValidationSettings(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<IdentityTokenConfiguration>()
            .Bind(configuration.GetSection("Identity:Tokens"))
            .Validate(options => !string.IsNullOrWhiteSpace(options.Issuer) && !string.IsNullOrWhiteSpace(options.Audience) &&
                options.SigningKeys.Count > 0 &&
                options.SigningKeys.All(key => !string.IsNullOrWhiteSpace(key.Kid) &&
                    IdentityConfigurationReader.TryReadKey(key, out _)) &&
                options.SigningKeys.Select(key => key.Kid).Distinct(StringComparer.Ordinal).Count() == options.SigningKeys.Count,
                "Identity token validation settings are invalid.")
            .ValidateOnStart();
        services.AddSingleton(provider =>
        {
            var options = provider.GetRequiredService<IOptions<IdentityTokenConfiguration>>().Value;
            var keys = options.SigningKeys.Select(key =>
            {
                if (!IdentityConfigurationReader.TryReadKey(key, out var bytes))
                {
                    throw new OptionsValidationException(nameof(IdentityTokenConfiguration), typeof(IdentityTokenConfiguration),
                        ["Identity signing key configuration is invalid."]);
                }

                return new IdentitySigningKey(key.Kid, bytes);
            }).ToArray();
            return new IdentityTokenSettings(options.Issuer, options.Audience, options.AccessTokenLifetime,
                options.RefreshTokenLifetime, keys);
        });
        return services;
    }

    public static TokenValidationParameters CreateParameters(IdentityTokenSettings settings)
    {
        var keys = settings.SigningKeys.Select(key => new SymmetricSecurityKey(key.Key) { KeyId = key.Kid }).ToArray();
        return new TokenValidationParameters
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
    }

    public static bool TryReadSession(ClaimsPrincipal? principal, out Guid userId, out long credentialVersion)
    {
        credentialVersion = 0;
        var versionClaim = principal?.FindFirst("credential_version")?.Value;
        return Guid.TryParse(principal?.FindFirst("sub")?.Value, out userId) &&
            (versionClaim is null ||
                (long.TryParse(versionClaim, NumberStyles.None, CultureInfo.InvariantCulture, out credentialVersion) &&
                    credentialVersion >= 0));
    }
}
