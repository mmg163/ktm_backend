using Ktm.Binding.Application;
using Ktm.Binding.Infrastructure;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.DataSaver.IntegrationTests.Support;
using Ktm.HostedServices;
using Ktm.HostedServices.Hosting;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit.Abstractions;
using Npgsql;

namespace Ktm.DataSaver.IntegrationTests.Host;

public sealed class BindingWorkerIntegrationTests(ITestOutputHelper output) : IAsyncLifetime
{
    private readonly PostgresFixture database = new();
    public Task InitializeAsync() => database.InitializeAsync();
    public Task DisposeAsync() => database.DisposeAsync();
    [Fact]
    public async Task Advisory_lock_allows_only_one_active_connection_and_releases_on_disconnect()
    {
        var bindingDatabase = new BindingDatabase(database.AppDataSource, database.AppConnectionString);
        await using var first = await bindingDatabase.OpenLockConnectionAsync(CancellationToken.None);
        await using var second = await bindingDatabase.OpenLockConnectionAsync(CancellationToken.None);
        Assert.True(await BindingProcessor.TryAcquireAsync(first, CancellationToken.None));
        Assert.False(await BindingProcessor.TryAcquireAsync(second, CancellationToken.None));
        await first.CloseAsync();
        Assert.True(await BindingProcessor.TryAcquireAsync(second, CancellationToken.None));
    }

    [Fact]
    public async Task Primary_cursor_gap_scan_and_failed_resolution_preserve_each_event()
    {
        await using var connection = await database.AppDataSource.OpenConnectionAsync();
        var processor = CreateProcessor(new ThrowingResolver());
        var current = DateTime.UtcNow;
        var first = Guid.NewGuid();
        var later = Guid.NewGuid();
        var late = Guid.NewGuid();
        await using (var reset = new NpgsqlCommand("UPDATE ktm.binding_state SET received_at=@at,event_id=@id WHERE worker='binding'", connection))
        {
            reset.Parameters.AddWithValue("at", DateTime.SpecifyKind(current.AddMinutes(-4), DateTimeKind.Unspecified));
            reset.Parameters.AddWithValue("id", Guid.Empty);
            await reset.ExecuteNonQueryAsync();
        }
        await InsertEvent(connection, first, current.AddMinutes(-3), "error");
        await InsertEvent(connection, later, current.AddMinutes(-1), "normal");
        Assert.Equal(2, await processor.ProcessPrimaryAsync(connection, 100, TimeSpan.Zero, CancellationToken.None));
        await InsertEvent(connection, late, current.AddMinutes(-2), "late");
        Assert.Equal(0, await processor.ProcessPrimaryAsync(connection, 100, TimeSpan.Zero, CancellationToken.None));
        Assert.Equal(1, await processor.ProcessGapAsync(connection, 100, TimeSpan.FromMinutes(10), TimeSpan.Zero, CancellationToken.None));
        Assert.Equal(0, await processor.ProcessGapAsync(connection, 100, TimeSpan.FromMinutes(10), TimeSpan.Zero, CancellationToken.None));
        Assert.Equal("internal", await Reason(connection, first));
        Assert.Equal("identifier_not_found", await Reason(connection, late));
        await using var count = new NpgsqlCommand("SELECT count(*) FROM ktm.event_bindings WHERE event_id = ANY(@ids)", connection);
        count.Parameters.AddWithValue("ids", new[] { first, later, late });
        Assert.Equal(3L, (long)(await count.ExecuteScalarAsync())!);
    }

    [Fact]
    public async Task Failed_batch_rolls_back_results_and_cursor_then_retry_completes()
    {
        await using var connection = await database.AppDataSource.OpenConnectionAsync();
        var now = DateTime.UtcNow;
        await using (var reset = new NpgsqlCommand("UPDATE ktm.binding_state SET received_at=@at,event_id=@id WHERE worker='binding'", connection))
        {
            reset.Parameters.AddWithValue("at", DateTime.SpecifyKind(now.AddSeconds(-30), DateTimeKind.Unspecified));
            reset.Parameters.AddWithValue("id", Guid.Empty);
            await reset.ExecuteNonQueryAsync();
        }
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        await InsertEvent(connection, first, now.AddSeconds(-20), "normal");
        await InsertEvent(connection, second, now.AddSeconds(-10), "invalid");
        var bad = CreateProcessor(new InvalidEmployeeResolver());
        await Assert.ThrowsAsync<PostgresException>(() => bad.ProcessPrimaryAsync(connection, 100, TimeSpan.Zero, CancellationToken.None));
        await using (var count = new NpgsqlCommand("SELECT count(*) FROM ktm.event_bindings WHERE event_id=ANY(@ids)", connection))
        {
            count.Parameters.AddWithValue("ids", new[] { first, second });
            Assert.Equal(0L, (long)(await count.ExecuteScalarAsync())!);
        }
        var good = CreateProcessor(new ThrowingResolver());
        Assert.Equal(2, await good.ProcessPrimaryAsync(connection, 100, TimeSpan.Zero, CancellationToken.None));
        Assert.Equal(0, await good.ProcessPrimaryAsync(connection, 100, TimeSpan.Zero, CancellationToken.None));
        Assert.Equal("identifier_not_found", await Reason(connection, first));
        Assert.Equal("identifier_not_found", await Reason(connection, second));
    }

    [Fact]
    public async Task Gap_scan_processes_all_pages_and_does_not_include_expired_records()
    {
        await using var connection = await database.AppDataSource.OpenConnectionAsync();
        var now = DateTime.UtcNow;
        var expired = Guid.NewGuid();
        var recent = new[] { Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid() };
        await InsertEvent(connection, expired, now.AddMinutes(-11), "expired");
        foreach (var id in recent) await InsertEvent(connection, id, now.AddMinutes(-1), "recent");
        var processor = CreateProcessor(new ThrowingResolver());
        while (await processor.ProcessGapAsync(connection, 1, TimeSpan.FromMinutes(10), TimeSpan.Zero, CancellationToken.None) > 0) { }
        await using var command = new NpgsqlCommand("SELECT count(*) FROM ktm.event_bindings WHERE event_id=ANY(@ids)", connection);
        command.Parameters.AddWithValue("ids", recent);
        Assert.Equal(3L, (long)(await command.ExecuteScalarAsync())!);
        await using var absent = new NpgsqlCommand("SELECT count(*) FROM ktm.event_bindings WHERE event_id=@id", connection);
        absent.Parameters.AddWithValue("id", expired);
        Assert.Equal(0L, (long)(await absent.ExecuteScalarAsync())!);
    }
    [Fact]
    public async Task Worker_recovers_after_database_outage_without_losing_events()
    {
        await using var stoppedDatabase = await StoppableDatabase.StartAsync();
        await using var dataSource = NpgsqlDataSource.Create(stoppedDatabase.AppConnectionString);
        var bindingDatabase = new BindingDatabase(dataSource, stoppedDatabase.AppConnectionString);
        var readiness = new BindingReadiness(bindingDatabase);
        var snapshots = new BindingSnapshotProvider(dataSource, TimeProvider.System, TimeSpan.FromSeconds(30));
        var processor = new BindingProcessor(new PersonResolver(), snapshots, TimeProvider.System, new BindingMetrics());
        var options = Options.Create(new BindingOptions { PollInterval = TimeSpan.FromMilliseconds(100), SafetyLag = TimeSpan.Zero });
        var worker = new BindingWorker(bindingDatabase, processor, snapshots, readiness, options, TimeProvider.System,
            NullLogger<BindingWorker>.Instance);
        await worker.StartAsync(CancellationToken.None);
        try
        {
            await Wait.UntilAsync(async () => await readiness.IsReadyAsync(CancellationToken.None), "binding readiness", TimeSpan.FromSeconds(20));
            await stoppedDatabase.StopAsync();
            await Wait.UntilAsync(async () => !await readiness.IsReadyAsync(CancellationToken.None), "binding unavailable", TimeSpan.FromSeconds(20));
            await stoppedDatabase.RestartAsync();
            var id = Guid.NewGuid();
            await using (var connection = await dataSource.OpenConnectionAsync()) await InsertEvent(connection, id, DateTime.UtcNow.AddSeconds(-1), "after-recovery");
            await Wait.UntilAsync(async () =>
            {
                try
                {
                    await using var connection = await dataSource.OpenConnectionAsync();
                    await using var check = new NpgsqlCommand("SELECT count(*) FROM ktm.event_bindings WHERE event_id=@id", connection);
                    check.Parameters.AddWithValue("id", id);
                    return (long)(await check.ExecuteScalarAsync())! == 1;
                }
                catch (NpgsqlException) { return false; }
            }, "binding after database recovery", TimeSpan.FromSeconds(40));
        }
        finally
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await worker.StopAsync(timeout.Token);
            worker.Dispose();
        }
    }

    [Fact]
    public async Task Cursor_and_gap_queries_expose_execution_plans()
    {
        await using var connection = await database.AppDataSource.OpenConnectionAsync();
        var id = Guid.NewGuid();
        await InsertEvent(connection, id, DateTime.UtcNow.AddMinutes(-1), "plan");
        foreach (var sql in new[]
        {
            "EXPLAIN (ANALYZE, BUFFERS) SELECT event_id FROM ktm.events WHERE (received_at,event_id) > (now()::timestamp - interval '1 day', '00000000-0000-0000-0000-000000000000'::uuid) ORDER BY received_at,event_id LIMIT 500",
            "EXPLAIN (ANALYZE, BUFFERS) SELECT e.event_id FROM ktm.events e WHERE e.received_at >= now()::timestamp - interval '10 minutes' AND NOT EXISTS (SELECT 1 FROM ktm.event_bindings b WHERE b.event_id=e.event_id AND b.occurred_at=e.occurred_at) ORDER BY e.received_at,e.event_id LIMIT 500"
        })
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await using var reader = await command.ExecuteReaderAsync();
            var lines = new List<string>();
            while (await reader.ReadAsync()) lines.Add(reader.GetString(0));
            Assert.Contains(lines, line => line.Contains("Execution Time", StringComparison.Ordinal));
            output.WriteLine(string.Join(Environment.NewLine, lines));
        }
    }
    [Fact]
    public async Task Rebind_restarts_from_earliest_affected_time_after_new_generation()
    {
        await using var connection = await database.AppDataSource.OpenConnectionAsync();
        var snapshot = new MutableSnapshot();
        var processor = new BindingProcessor(new GenerationResolver(), snapshot, TimeProvider.System, new BindingMetrics());
        var now = DateTime.UtcNow;
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        await InsertEvent(connection, first, now.AddMinutes(-34), "generation-first", now.AddHours(5));
        await InsertEvent(connection, second, now.AddMinutes(-33), "generation-second", now.AddHours(6));
        await processor.ProcessGapAsync(connection, 100, TimeSpan.FromHours(1), TimeSpan.Zero, CancellationToken.None);
        await Signal(connection, now.AddHours(4));
        snapshot.Value = "one";
        Assert.Equal(1, await processor.ProcessRebindAsync(connection, 1, CancellationToken.None));
        await Signal(connection, now.AddHours(4));
        snapshot.Value = "two";
        while (await processor.ProcessRebindAsync(connection, 1, CancellationToken.None) > 0) { }
        Assert.Equal("two", await Reason(connection, first));
        Assert.Equal("two", await Reason(connection, second));
        await using var history = new NpgsqlCommand("SELECT count(*) FROM ktm.event_bindings WHERE event_id=@id", connection);
        history.Parameters.AddWithValue("id", first);
        Assert.Equal(3L, (long)(await history.ExecuteScalarAsync())!);
    }

    [Fact]
    public async Task Readiness_requires_loaded_snapshot_and_live_database()
    {
        await using var dataSource = NpgsqlDataSource.Create(database.AppConnectionString);
        var readiness = new BindingReadiness(new BindingDatabase(dataSource, database.AppConnectionString));
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(readiness);
        services.AddHealthChecks().AddCheck<BindingReadiness>("binding");
        await using var provider = services.BuildServiceProvider();
        var health = provider.GetRequiredService<HealthCheckService>();
        Assert.Equal(HealthStatus.Unhealthy, (await health.CheckHealthAsync()).Status);
        readiness.MarkLoaded();
        Assert.Equal(HealthStatus.Healthy, (await health.CheckHealthAsync()).Status);
        await dataSource.DisposeAsync();
        Assert.Equal(HealthStatus.Unhealthy, (await health.CheckHealthAsync()).Status);
    }

    private static BindingProcessor CreateProcessor(IPersonResolver resolver) =>
        new(resolver, new MutableSnapshot(), TimeProvider.System, new BindingMetrics());

    private static async Task InsertEvent(NpgsqlConnection connection, Guid id, DateTime received, string person, DateTime? occurred = null)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO ktm.events(event_id,source,source_event_id,occurred_at,received_at,event_type,
                device_id,external_person_id,trust,payload,schema_version)
            VALUES (@id,'skud',@source_id,@occurred,@received,'access','device',@person,100,'{}',1)
            """, connection);
        command.Parameters.AddWithValue("id", id);
        command.Parameters.AddWithValue("source_id", id.ToString());
        command.Parameters.AddWithValue("occurred", DateTime.SpecifyKind(occurred ?? received, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue("received", DateTime.SpecifyKind(received, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue("person", person);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task Signal(NpgsqlConnection connection, DateTime affected)
    {
        await using var command = new NpgsqlCommand("SELECT ktm.signal_binding_rebind(@from)", connection);
        command.Parameters.AddWithValue("from", DateTime.SpecifyKind(affected, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<string> Reason(NpgsqlConnection connection, Guid id)
    {
        await using var command = new NpgsqlCommand("SELECT reason FROM ktm.event_bindings_current WHERE event_id=@id", connection);
        command.Parameters.AddWithValue("id", id);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    private sealed class MutableSnapshot : IBindingSnapshotProvider
    {
        public string Value { get; set; } = "initial";
        public Task<BindingSnapshot> GetSnapshotAsync(bool forceRefresh, CancellationToken cancellationToken) =>
            Task.FromResult(new BindingSnapshot([], [], [new BindingEmployee(Guid.Empty, Value)]));
    }

    private sealed class GenerationResolver : IPersonResolver
    {
        public BindingResolution Resolve(BindingEvent bindingEvent, BindingSnapshot snapshot) =>
            new("unmatched", null, [], "none", null, snapshot.Employees[0].TabNumber!);
    }

    private sealed class InvalidEmployeeResolver : IPersonResolver
    {
        public BindingResolution Resolve(BindingEvent bindingEvent, BindingSnapshot snapshot) =>
            bindingEvent.ExternalPersonId == "invalid"
                ? new BindingResolution("bound", Guid.NewGuid(), [], "identifier", null, "ok")
                : new BindingResolution("unmatched", null, [], "none", null, "identifier_not_found");
    }
    private sealed class ThrowingResolver : IPersonResolver
    {
        public BindingResolution Resolve(BindingEvent bindingEvent, BindingSnapshot snapshot)
        {
            if (bindingEvent.ExternalPersonId == "error") throw new InvalidOperationException("synthetic");
            return new("unmatched", null, [], "none", null, "identifier_not_found");
        }
    }
}
