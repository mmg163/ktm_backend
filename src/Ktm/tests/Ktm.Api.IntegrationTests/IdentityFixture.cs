using Ktm.DataSaver.IntegrationTests.Postgres;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class IdentityFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer container = DatabaseProvisioner.NewBuilder().Build();
    public string AdminConnectionString => container.GetConnectionString();
    public string AppConnectionString => DatabaseProvisioner.ConnectionFor(AdminConnectionString, "ktm_app", DatabaseProvisioner.AppPassword);
    public string MigratorConnectionString => DatabaseProvisioner.ConnectionFor(AdminConnectionString, "ktm_migrator", DatabaseProvisioner.MigratorPassword);
    public WebApplicationFactory<Program> Factory { get; private set; } = null!;
    public CapturedLogs Logs { get; } = new();

    public async Task InitializeAsync()
    {
        await container.StartAsync();
        await DatabaseProvisioner.ProvisionAsync(AdminConnectionString);
        var connection = new NpgsqlConnectionStringBuilder(AppConnectionString);
        var settings = new Dictionary<string, string?>
        {
            ["Identity:Providers"] = null,
            ["Identity:Providers:0"] = "fake",
            ["Identity:Tokens:Issuer"] = "ktm-integration-tests",
            ["Identity:Tokens:Audience"] = "ktm-api-tests",
            ["Identity:Tokens:SigningKeys:0:Kid"] = "test-key",
            ["Identity:Tokens:SigningKeys:0:Key"] = Convert.ToBase64String(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray()),
            ["Identity:Login:MinDuration"] = "00:00:00",
            ["Ktm:Api:Postgres:Host"] = connection.Host,
            ["Ktm:Api:Postgres:Port"] = connection.Port.ToString(),
            ["Ktm:Api:Postgres:Database"] = connection.Database,
            ["Ktm:Api:Postgres:Username"] = connection.Username,
            ["Ktm:Api:Postgres:Password"] = connection.Password
        };
        Factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.UseEnvironment("Test");
            builder.ConfigureAppConfiguration(config => config.AddInMemoryCollection(settings));
            foreach (var (key, value) in settings) builder.UseSetting(key, value);
            builder.ConfigureLogging(logging =>
            {
                logging.ClearProviders();
                logging.AddProvider(Logs);
            });
        });
    }

    public async Task DisposeAsync()
    {
        await Factory.DisposeAsync();
        await container.DisposeAsync();
    }
}

public sealed class CapturedLogs : ILoggerProvider
{
    private readonly System.Collections.Concurrent.ConcurrentQueue<string> entries = new();
    public string Text => string.Join('\n', entries);
    public ILogger CreateLogger(string categoryName) => new CaptureLogger(entries);
    public void Dispose() { }

    private sealed class CaptureLogger(System.Collections.Concurrent.ConcurrentQueue<string> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            entries.Enqueue(formatter(state, exception) + exception);
    }
}
