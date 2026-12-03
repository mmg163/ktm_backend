using System.Text;
using Ktm.Identity.Application;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Ktm.Identity.Infrastructure;

public sealed record IdentitySigningKey(string Kid, byte[] Key);

public sealed record IdentityTokenSettings(string Issuer, string Audience, TimeSpan AccessTokenLifetime,
    TimeSpan RefreshTokenLifetime, IReadOnlyList<IdentitySigningKey> SigningKeys);

public sealed class IdentityConfiguration
{
    public string[] Providers { get; set; } = [];
    public IdentityTokenConfiguration Tokens { get; set; } = new();
    public IdentityLoginConfiguration Login { get; set; } = new();
    public IdentitySeedConfiguration Seed { get; set; } = new();
    internal bool MixedProviderFormats { get; set; }
}

public sealed class IdentityTokenConfiguration
{
    public TimeSpan AccessTokenLifetime { get; set; } = TimeSpan.FromMinutes(15);
    public TimeSpan RefreshTokenLifetime { get; set; } = TimeSpan.FromDays(14);
    public string Issuer { get; set; } = "";
    public string Audience { get; set; } = "";
    public List<IdentitySigningKeyConfiguration> SigningKeys { get; set; } = [];
}

public sealed class IdentitySigningKeyConfiguration
{
    public string Kid { get; set; } = "";
    public string? Key { get; set; }
    public string? Key_FILE { get; set; }
}

public sealed class IdentityLoginConfiguration
{
    public TimeSpan MinDuration { get; set; } = TimeSpan.FromMilliseconds(250);
}

public sealed class IdentitySeedConfiguration
{
    public bool Enabled { get; set; }
    public string? AdminPassword_FILE { get; set; }
    public string? DemoPassword_FILE { get; set; }
    public string? DemoEmployees { get; set; }

    internal bool TryGetDemoEmployees(out Dictionary<string, string> mappings)
    {
        mappings = new(StringComparer.OrdinalIgnoreCase);
        if (string.IsNullOrWhiteSpace(DemoEmployees)) return true;
        foreach (var entry in DemoEmployees.Split(',', StringSplitOptions.TrimEntries))
        {
            var pair = entry.Split('=', 2, StringSplitOptions.TrimEntries);
            if (pair.Length != 2 || pair[0] is not ("demo.employee" or "demo.manager") ||
                pair[1].Length is 0 or > 20 || !mappings.TryAdd(pair[0], pair[1]))
                return false;
        }
        return true;
    }
}

internal sealed class IdentityConfigurationValidator(IServiceScopeFactory scopeFactory, string environmentName)
    : IValidateOptions<IdentityConfiguration>
{
    public ValidateOptionsResult Validate(string? name, IdentityConfiguration options)
    {
        if (options.MixedProviderFormats || options.Providers.Length == 0 ||
            options.Providers.Any(string.IsNullOrWhiteSpace) ||
            options.Providers.Distinct(StringComparer.OrdinalIgnoreCase).Count() != options.Providers.Length)
        {
            return ValidateOptionsResult.Fail("Identity:Providers must contain unique, nonempty provider names in one format.");
        }
        if (!options.Seed.TryGetDemoEmployees(out _))
        {
            return ValidateOptionsResult.Fail("Identity:Seed:DemoEmployees must contain unique demo.employee or demo.manager mappings.");
        }

        using var scope = scopeFactory.CreateScope();
        var registered = scope.ServiceProvider.GetServices<IIdentityProvider>().Select(provider => provider.Name).ToArray();
        if (registered.Distinct(StringComparer.OrdinalIgnoreCase).Count() != registered.Length ||
            options.Providers.Any(provider => !registered.Contains(provider, StringComparer.OrdinalIgnoreCase)) ||
            (options.Providers.Contains("fake", StringComparer.OrdinalIgnoreCase) &&
             !environmentName.Equals("Development", StringComparison.OrdinalIgnoreCase) &&
             !environmentName.Equals("Test", StringComparison.OrdinalIgnoreCase)))
        {
            return ValidateOptionsResult.Fail("Identity:Providers contains an unknown or unavailable provider.");
        }

        var tokens = options.Tokens;
        if (string.IsNullOrWhiteSpace(tokens.Issuer) || string.IsNullOrWhiteSpace(tokens.Audience) ||
            tokens.AccessTokenLifetime < TimeSpan.FromSeconds(1) || tokens.AccessTokenLifetime.TotalSeconds > int.MaxValue ||
            tokens.RefreshTokenLifetime <= TimeSpan.Zero || options.Login.MinDuration < TimeSpan.Zero ||
            tokens.SigningKeys.Count == 0 || tokens.SigningKeys.Any(key => string.IsNullOrWhiteSpace(key.Kid)) ||
            tokens.SigningKeys.Select(key => key.Kid).Distinct(StringComparer.Ordinal).Count() != tokens.SigningKeys.Count)
        {
            return ValidateOptionsResult.Fail("Identity token settings are invalid.");
        }

        foreach (var key in tokens.SigningKeys)
        {
            if (!IdentityConfigurationReader.TryReadKey(key, out _))
            {
                return ValidateOptionsResult.Fail("Identity signing key configuration is invalid.");
            }
        }

        return ValidateOptionsResult.Success;
    }
}

internal static class IdentityConfigurationReader
{
    public static void Bind(IdentityConfiguration options, IConfiguration configuration)
    {
        var section = configuration.GetSection("Identity");
        section.GetSection("Tokens").Bind(options.Tokens);
        section.GetSection("Login").Bind(options.Login);
        section.GetSection("Seed").Bind(options.Seed);
        var providers = section.GetSection("Providers");
        var values = providers.GetChildren().ToArray();
        options.MixedProviderFormats = providers.Value is not null && values.Length != 0;
        options.Providers = providers.Value is not null
            ? providers.Value.Split(',').Select(value => value.Trim()).ToArray()
            : values.Select(value => value.Value?.Trim() ?? "").ToArray();
    }

    public static bool TryReadKey(IdentitySigningKeyConfiguration settings, out byte[] key)
    {
        key = [];
        var hasKey = !string.IsNullOrWhiteSpace(settings.Key);
        var hasFile = !string.IsNullOrWhiteSpace(settings.Key_FILE);
        if (hasKey == hasFile)
        {
            return false;
        }

        try
        {
            var encoded = hasFile ? File.ReadAllText(settings.Key_FILE!, Encoding.UTF8).Trim() : settings.Key!;
            key = Convert.FromBase64String(encoded);
            return key.Length >= 32;
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException or FormatException)
        {
            return false;
        }
    }
}

public static class IdentityRegistration
{
    public static IServiceCollection AddIdentityInfrastructure(this IServiceCollection services,
        IConfiguration configuration, string environmentName)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.AddOptions<LocalAuthOptions>()
            .Bind(configuration.GetSection("Identity:Local"))
            .Validate(local => local.MinPasswordLength is > 0 and <= LocalAuthOptions.MaxPasswordLength &&
                local.MaxFailedAttempts > 0 && local.LockoutMinutes > 0 &&
                Argon2PasswordHasher.HasSupportedParameters(local.Argon2.MemoryKiB, local.Argon2.Iterations,
                    local.Argon2.Parallelism), "Identity:Local password or Argon2 settings are invalid.")
            .ValidateOnStart();
        services.TryAddSingleton<IPasswordHasher, Argon2PasswordHasher>();
        services.AddOptions<IdentityConfiguration>()
            .Configure(options => IdentityConfigurationReader.Bind(options, configuration))
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<IdentityConfiguration>>(provider =>
            new IdentityConfigurationValidator(provider.GetRequiredService<IServiceScopeFactory>(), environmentName));
        services.AddSingleton(provider =>
        {
            var options = provider.GetRequiredService<IOptions<IdentityConfiguration>>().Value;
            var keys = options.Tokens.SigningKeys.Select(key =>
            {
                if (!IdentityConfigurationReader.TryReadKey(key, out var bytes))
                {
                    throw new OptionsValidationException(nameof(IdentityConfiguration), typeof(IdentityConfiguration),
                        ["Identity signing key configuration is invalid."]);
                }
                return new IdentitySigningKey(key.Kid, bytes);
            }).ToArray();
            return new IdentityTokenSettings(options.Tokens.Issuer, options.Tokens.Audience,
                options.Tokens.AccessTokenLifetime, options.Tokens.RefreshTokenLifetime, keys);
        });
        services.AddSingleton(provider =>
        {
            var options = provider.GetRequiredService<IOptions<IdentityConfiguration>>().Value;
            return new AuthOptions
            {
                Providers = options.Providers,
                AccessTokenLifetime = options.Tokens.AccessTokenLifetime,
                RefreshTokenLifetime = options.Tokens.RefreshTokenLifetime,
                MinLoginDuration = options.Login.MinDuration
            };
        });
        services.AddIdentityApplication();
        services.AddIdentitySessionReader();
        services.AddScoped<ILocalPasswordService, LocalPasswordService>();
        services.AddScoped<IEffectiveAccessReader, EffectiveAccessReader>();
        services.AddScoped<AccessAdministrationService>();
        services.AddScoped<IAccessAdministration>(provider => provider.GetRequiredService<AccessAdministrationService>());
        services.AddScoped<ILocalUsersAdministration>(provider => provider.GetRequiredService<AccessAdministrationService>());
        services.AddScoped<IUserStore, UserStore>();
        services.AddScoped<IRefreshTokenStore, RefreshTokenStore>();
        services.AddSingleton<IAccessTokenIssuer, JwtAccessTokenIssuer>();
        services.TryAddSingleton<IAuditSink, LoggingAuditSink>();
        if (environmentName.Equals("Development", StringComparison.OrdinalIgnoreCase) ||
            environmentName.Equals("Test", StringComparison.OrdinalIgnoreCase))
        {
            services.AddIdentityProvider<FakeIdentityProvider>();
        }
        return services;
    }

    public static IServiceCollection AddIdentityApplication(this IServiceCollection services)
    {
        services.AddScoped<AuthOrchestrator>();
        return services;
    }

    public static IServiceCollection AddIdentityProvider<TProvider>(this IServiceCollection services)
        where TProvider : class, IIdentityProvider
    {
        services.AddScoped<IIdentityProvider, TProvider>();
        return services;
    }

    public static IServiceCollection AddLocalIdentityProvider(this IServiceCollection services)
    {
        services.AddSingleton<LocalAdminSeedService>();
        services.AddHostedService(provider => provider.GetRequiredService<LocalAdminSeedService>());
        services.AddSingleton<LocalDemoSeedService>();
        services.AddHostedService(provider => provider.GetRequiredService<LocalDemoSeedService>());
        return services.AddIdentityProvider<LocalIdentityProvider>();
    }
}
