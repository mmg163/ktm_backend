using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Xunit;

namespace Ktm.Identity.Tests;

public sealed class IdentityInfrastructureTests
{
    private static readonly string CurrentKey = Convert.ToBase64String(Enumerable.Repeat((byte)1, 32).ToArray());
    private static readonly string OldKey = Convert.ToBase64String(Enumerable.Repeat((byte)2, 32).ToArray());

    [Fact]
    public async Task Issuer_UsesCurrentKeyAndPublishesProfileClaims()
    {
        using var services = CreateServices(ValidConfiguration());
        var issuer = services.GetRequiredService<IAccessTokenIssuer>();
        var now = DateTimeOffset.UtcNow;
        var user = new IdentityUser(Guid.NewGuid(), "ivanov", "fake", "external", "Иван", ["operators", "staff"], null, true, now);

        var result = issuer.Issue(user, now);
        var jwt = new JsonWebToken(result.Value);
        Assert.Equal("current", jwt.Kid);
        Assert.Equal(user.Id.ToString(), jwt.Subject);
        Assert.Equal("Иван", jwt.GetClaim("name").Value);
        Assert.Equal(["operators", "staff"], jwt.Claims.Where(claim => claim.Type == "groups").Select(claim => claim.Value).ToArray());
        Assert.Equal(900, result.ExpiresIn);
        Assert.Equal(now.AddMinutes(15).ToUnixTimeSeconds(), new DateTimeOffset(jwt.ValidTo).ToUnixTimeSeconds());
        var validation = await new JsonWebTokenHandler().ValidateTokenAsync(result.Value, ValidationParameters(CurrentKey));
        Assert.True(validation.IsValid);
    }

    [Fact]
    public async Task OldKeyToken_IsValidUntilOldKeyIsRemoved()
    {
        var oldConfig = ValidConfiguration();
        oldConfig["Identity:Tokens:SigningKeys:0:Kid"] = "old";
        oldConfig["Identity:Tokens:SigningKeys:0:Key"] = OldKey;
        using var oldServices = CreateServices(oldConfig);
        var issuer = oldServices.GetRequiredService<IAccessTokenIssuer>();
        var user = new IdentityUser(Guid.NewGuid(), "a", "fake", "external", "A", [], null, true, null);
        var token = issuer.Issue(user, DateTimeOffset.UtcNow).Value;

        var validation = ValidationParameters(CurrentKey);
        validation.IssuerSigningKeys = [new SymmetricSecurityKey(Convert.FromBase64String(CurrentKey)) { KeyId = "current" },
            new SymmetricSecurityKey(Convert.FromBase64String(OldKey)) { KeyId = "old" }];
        Assert.True((await new JsonWebTokenHandler().ValidateTokenAsync(token, validation)).IsValid);
        validation.IssuerSigningKeys = [new SymmetricSecurityKey(Convert.FromBase64String(CurrentKey)) { KeyId = "current" }];
        Assert.False((await new JsonWebTokenHandler().ValidateTokenAsync(token, validation)).IsValid);
    }

    [Theory]
    [InlineData("Identity:Providers", "")]
    [InlineData("Identity:Providers", "missing")]
    [InlineData("Identity:Providers", "fake,fake")]
    [InlineData("Identity:Tokens:SigningKeys:0:Key", "c2hvcnQ=")]
    [InlineData("Identity:Tokens:SigningKeys:0:Key_FILE", "does-not-exist")]
    public void InvalidConfiguration_RejectsStartupWithoutSecretInMessage(string key, string value)
    {
        var config = ValidConfiguration();
        config[key] = value;
        if (key.EndsWith("Key_FILE", StringComparison.Ordinal))
        {
            config.Remove("Identity:Tokens:SigningKeys:0:Key");
        }
        using var services = CreateServices(config);
        var error = Assert.Throws<OptionsValidationException>(() => services.GetRequiredService<IOptions<IdentityConfiguration>>().Value);
        if (value.Length != 0)
        {
            Assert.DoesNotContain(value, error.Message, StringComparison.Ordinal);
        }
        Assert.DoesNotContain(CurrentKey, error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void FakeProvider_IsRejectedInProduction()
    {
        using var services = CreateServices(ValidConfiguration(), "Production");
        Assert.Throws<OptionsValidationException>(() => services.GetRequiredService<IOptions<IdentityConfiguration>>().Value);
    }

    [Fact]
    public void CsvAndIndexedProviderForms_CannotBeMixed()
    {
        var config = ValidConfiguration();
        config["Identity:Providers:0"] = "fake";
        using var services = CreateServices(config);
        Assert.Throws<OptionsValidationException>(() => services.GetRequiredService<IOptions<IdentityConfiguration>>().Value);
    }

    [Fact]
    public void IndexedProviders_AreResolvedInConfiguredOrder()
    {
        var config = ValidConfiguration();
        config.Remove("Identity:Providers");
        config["Identity:Providers:0"] = "other";
        config["Identity:Providers:1"] = "fake";
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(config).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddIdentityInfrastructure(configuration, "Test");
        services.AddIdentityProvider<OtherIdentityProvider>();
        using var provider = services.BuildServiceProvider();

        Assert.Equal(["other", "fake"], provider.GetRequiredService<AuthOptions>().Providers);
    }

    [Fact]
    public void SigningKeyFile_IsReadAndDecoded()
    {
        var file = Path.GetTempFileName();
        try
        {
            File.WriteAllText(file, CurrentKey + "\n");
            var config = ValidConfiguration();
            config.Remove("Identity:Tokens:SigningKeys:0:Key");
            config["Identity:Tokens:SigningKeys:0:Key_FILE"] = file;
            using var services = CreateServices(config);
            Assert.Equal(Convert.FromBase64String(CurrentKey), services.GetRequiredService<IdentityTokenSettings>().SigningKeys[0].Key);
        }
        finally
        {
            File.Delete(file);
        }
    }

    [Fact]
    public async Task AuditSink_LogsEventFieldsWithoutSecrets()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(ValidConfiguration()).Build();
        var capture = new CapturingLoggerProvider();
        var services = new ServiceCollection();
        services.AddLogging(builder => builder.AddProvider(capture));
        services.AddIdentityInfrastructure(config, "Test");
        using var provider = services.BuildServiceProvider();
        var userId = Guid.NewGuid();
        var when = DateTimeOffset.UtcNow;
        var audit = provider.GetRequiredService<IAuditSink>();

        foreach (var type in new[] { "login_success", "login_failure", "logout", "lockout" })
        {
            await audit.WriteAsync(new IdentityAuditEvent(type, when, userId, "ivanov", "fake", "invalid_credentials", "trace"), CancellationToken.None);
        }

        Assert.Equal(4, capture.Events.Count);
        foreach (var entry in capture.Events)
        {
            Assert.Equal(userId, entry["UserId"]);
            Assert.Equal(when, entry["OccurredAt"]);
            Assert.Equal("ivanov", entry["Login"]);
            Assert.Equal("fake", entry["Provider"]);
            Assert.Equal("invalid_credentials", entry["Reason"]);
            Assert.Equal("trace", entry["TraceId"]);
        }
        Assert.Equal(new[] { "login_success", "login_failure", "logout", "lockout" }, capture.Events.Select(entry => entry["EventType"]));
    }

    private sealed class OtherIdentityProvider : IIdentityProvider
    {
        public string Name => "other";
        public bool SupportsPasswordChange => false;
        public Task<IdentityAuthResult> AuthenticateAsync(string login, string secret, CancellationToken cancellationToken) =>
            Task.FromResult(new IdentityAuthResult(IdentityAuthStatus.AccountNotFound));
    }

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        public List<Dictionary<string, object?>> Events { get; } = [];
        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Events);
        public void Dispose() { }
    }

    private sealed class CaptureLogger(List<Dictionary<string, object?>> events) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (state is IEnumerable<KeyValuePair<string, object?>> fields)
            {
                events.Add(fields.ToDictionary(field => field.Key, field => field.Value));
            }
        }
    }

    private static ServiceProvider CreateServices(Dictionary<string, string?> values, string environment = "Test")
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddIdentityInfrastructure(configuration, environment);
        return services.BuildServiceProvider();
    }

    [Fact]
    public void Local_password_configuration_binds_separate_options_and_validates_parameters()
    {
        var values = ValidConfiguration();
        values["Identity:Local:MinPasswordLength"] = "14";
        values["Identity:Local:LockoutMinutes"] = "24";
        values["Identity:Local:Argon2:MemoryKiB"] = "24576";
        using var services = CreateServices(values);
        var local = services.GetRequiredService<IOptions<LocalAuthOptions>>().Value;
        Assert.Equal(14, local.MinPasswordLength);
        Assert.Equal(24, local.LockoutMinutes);
        Assert.Equal(24576, local.Argon2.MemoryKiB);

        values["Identity:Local:Argon2:Iterations"] = "0";
        using var invalid = CreateServices(values);
        Assert.Throws<OptionsValidationException>(() =>
            invalid.GetRequiredService<IOptions<LocalAuthOptions>>().Value);
    }

    private static Dictionary<string, string?> ValidConfiguration() => new()
    {
        ["Identity:Providers"] = "fake",
        ["Identity:Tokens:Issuer"] = "ktm",
        ["Identity:Tokens:Audience"] = "ktm-api",
        ["Identity:Tokens:SigningKeys:0:Kid"] = "current",
        ["Identity:Tokens:SigningKeys:0:Key"] = CurrentKey
    };

    private static TokenValidationParameters ValidationParameters(string key) => new()
    {
        ValidIssuer = "ktm",
        ValidAudience = "ktm-api",
        ValidateIssuer = true,
        ValidateAudience = true,
        ValidateLifetime = true,
        ValidateIssuerSigningKey = true,
        IssuerSigningKey = new SymmetricSecurityKey(Convert.FromBase64String(key)) { KeyId = "current" },
        TryAllIssuerSigningKeys = false
    };
}
