using Ktm.Binding.Application;
using Ktm.Binding.Infrastructure;
using Ktm.HostedServices.Hosting;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Ktm.HostedServices;

public sealed class BindingDatabase(NpgsqlDataSource dataSource, string connectionString) : IAsyncDisposable
{
    public NpgsqlDataSource DataSource { get; } = dataSource;
    public async Task<NpgsqlConnection> OpenLockConnectionAsync(CancellationToken cancellationToken)
    {
        var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }
    public ValueTask DisposeAsync() => DataSource.DisposeAsync();
}

public static class BindingRegistration
{
    public static IServiceCollection AddBindingWorker(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddModuleDatabase<BindingDbContext>(configuration, "Ktm:Binding:Postgres");
        services.AddOptions<BindingOptions>().Bind(configuration.GetSection("Binding"))
            .Validate(o => o.PollInterval > TimeSpan.Zero && o.SafetyLag >= TimeSpan.Zero && o.BatchSize > 0 &&
                o.GapWindow > o.SafetyLag && o.CacheTtl > TimeSpan.Zero && o.ErrorSummaryInterval > TimeSpan.Zero &&
                o.GapScanInterval > TimeSpan.Zero, "Binding intervals and batch size are invalid.")
            .ValidateOnStart();
        services.AddSingleton(provider =>
        {
            var settings = provider.GetRequiredService<IOptionsMonitor<PostgresSettings>>().Get("Ktm:Binding:Postgres");
            var password = string.IsNullOrWhiteSpace(settings.Password_FILE) ? settings.Password : File.ReadAllText(settings.Password_FILE).TrimEnd('\r', '\n');
            var connection = new NpgsqlConnectionStringBuilder
            {
                Host = settings.Host, Port = settings.Port, Database = settings.Database,
                Username = settings.Username, Password = password, Timezone = "UTC"
            };
            return new BindingDatabase(NpgsqlDataSource.Create(connection.ConnectionString), connection.ConnectionString);
        });
        services.AddSingleton<IPersonResolver, PersonResolver>();
        services.AddSingleton<IBindingSnapshotProvider>(provider => new BindingSnapshotProvider(
            provider.GetRequiredService<BindingDatabase>().DataSource,
            provider.GetRequiredService<TimeProvider>(), provider.GetRequiredService<IOptions<BindingOptions>>().Value.CacheTtl));
        services.AddSingleton<BindingMetrics>();
        services.AddSingleton<BindingProcessor>();
        services.AddSingleton<BindingReadiness>();
        services.AddHealthChecks().AddCheck<BindingReadiness>("binding");
        services.AddHostedService<BindingWorker>();
        return services;
    }
}
