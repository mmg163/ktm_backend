using System.Diagnostics;
using System.Runtime.InteropServices;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.DataSaver.IntegrationTests.Support;
using Npgsql;
using Xunit.Abstractions;

namespace Ktm.DataSaver.IntegrationTests.Acceptance;

/// <summary>Измерения Binding на отдельной БД TimescaleDB и штатном фоновом хосте.</summary>
[Collection(PostgresCollection.Name)]
[Trait("Category", "Perf")]
public sealed class BindingPerformanceTests(PostgresFixture postgres, ITestOutputHelper output)
{
    [PerfFact("KTM_BINDING_PERF")]
    public async Task Idle_binding_becomes_visible_within_three_seconds()
    {
        await using var scenario = await Scenario.StartAsync(postgres.AdminConnectionString);
        await scenario.WarmUpAsync();
        await Task.Delay(TimeSpan.FromSeconds(2));

        var writeAndBind = Stopwatch.StartNew();
        await scenario.InsertAsync("latency", 0, 1);
        var clock = Stopwatch.StartNew();
        await scenario.WaitForBoundAsync("latency", 1, TimeSpan.FromSeconds(10));
        clock.Stop();
        writeAndBind.Stop();

        output.WriteLine($"Insert and binding time={writeAndBind.Elapsed.TotalMilliseconds:F0} ms.");
        await ReportAsync("latency", clock.Elapsed, 1);
        Assert.True(clock.Elapsed <= TimeSpan.FromSeconds(3), $"Binding visibility took {clock.Elapsed.TotalMilliseconds:F0} ms.");
    }

    [PerfFact("KTM_BINDING_PERF")]
    public async Task Ten_thousand_events_complete_within_budget_and_target_rate()
    {
        const int total = 10_000;
        await using var scenario = await Scenario.StartAsync(postgres.AdminConnectionString);
        await scenario.WarmUpAsync();

        var clock = Stopwatch.StartNew();
        await scenario.InsertAsync("batch", 0, total);
        await scenario.WaitForBoundAsync("batch", total, TimeSpan.FromSeconds(65));
        clock.Stop();

        await ReportAsync("batch", clock.Elapsed, total);
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(60), $"10,000 bindings took {clock.Elapsed.TotalSeconds:F2} seconds.");
        Assert.True(total / clock.Elapsed.TotalSeconds >= 200, $"Throughput was {total / clock.Elapsed.TotalSeconds:F2} events/s.");
    }

    [PerfFact("KTM_BINDING_PERF")]
    public async Task Peak_input_at_five_hundred_per_second_is_processed()
    {
        const int seconds = 20;
        const int batchSize = 50;
        const int total = 500 * seconds;
        await using var scenario = await Scenario.StartAsync(postgres.AdminConnectionString);
        await scenario.WarmUpAsync();

        var clock = Stopwatch.StartNew();
        for (var batch = 0; batch < total / batchSize; batch++)
        {
            var due = TimeSpan.FromMilliseconds(batch * 100);
            if (clock.Elapsed < due) await Task.Delay(due - clock.Elapsed);
            await scenario.InsertAsync("peak", batch * batchSize, batchSize);
        }

        var inputTime = clock.Elapsed;
        var pendingAtEnd = total - await scenario.CountBoundAsync("peak");
        var lagAtEnd = await scenario.OldestPendingLagAsync("peak");
        await scenario.WaitForBoundAsync("peak", total, TimeSpan.FromSeconds(65));
        var totalTime = clock.Elapsed;

        output.WriteLine($"Input duration={inputTime.TotalSeconds:F3}s, input rate={total / inputTime.TotalSeconds:F1}/s, " +
                         $"pending at end={pendingAtEnd}, oldest pending lag={lagAtEnd.TotalSeconds:F3}s, " +
                         $"drain time={(totalTime - inputTime).TotalSeconds:F3}s.");
        await ReportAsync("peak", totalTime, total);
        Assert.True(total / inputTime.TotalSeconds >= 500, $"Generator failed to sustain 500 events/s: {total / inputTime.TotalSeconds:F2} events/s.");
    }

    private async Task ReportAsync(string scenario, TimeSpan elapsed, int total)
    {
        var docker = await ThroughputPerfTests.RunAsync("docker", "info --format \"{{.ServerVersion}}, {{.NCPU}} CPU, {{.MemTotal}} bytes\"");
        var report = $"Binding {scenario}: at={DateTimeOffset.UtcNow:O}, OS={RuntimeInformation.OSDescription}, " +
                     $".NET={Environment.Version}, host CPUs={Environment.ProcessorCount}, " +
                     $"image={DatabaseProvisioner.Image}, Docker={docker.Trim()}, elapsed={elapsed.TotalSeconds:F3}s, " +
                     $"events={total}, effective rate={total / elapsed.TotalSeconds:F1}/s. " +
                     "Defaults: PollInterval=1s, SafetyLag=2s, BatchSize=500, GapWindow=10m, CacheTtl=30s.";
        output.WriteLine(report);
        Console.WriteLine(report);
    }

    private sealed class Scenario : IAsyncDisposable
    {
        private readonly PerfDatabase _database;
        private readonly Process _worker;
        private readonly Task<string> _stdout;
        private readonly Task<string> _stderr;

        private Scenario(PerfDatabase database, Process worker)
        {
            _database = database;
            _worker = worker;
            _stdout = worker.StandardOutput.ReadToEndAsync();
            _stderr = worker.StandardError.ReadToEndAsync();
        }

        public static async Task<Scenario> StartAsync(string adminConnectionString)
        {
            var database = await PerfDatabase.CreateAsync(adminConnectionString);
            try
            {
                await using var connection = new NpgsqlConnection(database.AdminConnectionString);
                await connection.OpenAsync();
                await using var seed = new NpgsqlCommand("""
                    INSERT INTO ktm.employees (id, display_name, last_name, full_name, full_name_norm)
                    VALUES ('00000000-0000-0000-0000-000000000001', 'Perf', 'Perf', 'Perf', 'perf');
                    INSERT INTO ktm.employee_identifiers (id, employee_id, source, external_id, valid_from, created_at)
                    VALUES ('00000000-0000-0000-0000-000000000002', '00000000-0000-0000-0000-000000000001',
                            'skud', 'perf-person', '2000-01-01', now() AT TIME ZONE 'UTC');
                    """, connection);
                await seed.ExecuteNonQueryAsync();

                var options = new NpgsqlConnectionStringBuilder(database.AppConnectionString);
                var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true };
                start.ArgumentList.Add(Path.Combine(AppContext.BaseDirectory, "Ktm.HostedServices.dll"));
                start.Environment["HostedServices__DataSaver__Enabled"] = "false";
                start.Environment["HostedServices__Binding__Enabled"] = "true";
                start.Environment["HostedServices__Directory__Enabled"] = "false";
                start.Environment["HostedServices__Interpretation__Enabled"] = "false";
                start.Environment["Binding__PollInterval"] = "00:00:01";
                start.Environment["Binding__SafetyLag"] = "00:00:02";
                start.Environment["Binding__BatchSize"] = "500";
                start.Environment["Binding__GapWindow"] = "00:10:00";
                start.Environment["Binding__GapScanInterval"] = "00:01:00";
                start.Environment["Binding__CacheTtl"] = "00:00:30";
                start.Environment["Binding__ErrorSummaryInterval"] = "00:05:00";
                start.Environment["Ktm__Binding__Postgres__Host"] = options.Host;
                start.Environment["Ktm__Binding__Postgres__Port"] = options.Port.ToString(System.Globalization.CultureInfo.InvariantCulture);
                start.Environment["Ktm__Binding__Postgres__Database"] = options.Database;
                start.Environment["Ktm__Binding__Postgres__Username"] = options.Username;
                start.Environment["Ktm__Binding__Postgres__Password"] = options.Password;
                return new Scenario(database, Process.Start(start) ?? throw new InvalidOperationException("Binding host did not start."));
            }
            catch
            {
                await database.DisposeAsync();
                throw;
            }
        }

        public async Task WarmUpAsync()
        {
            await InsertAsync("warmup", 0, 1);
            await WaitForBoundAsync("warmup", 1, TimeSpan.FromSeconds(30));
        }

        public async Task InsertAsync(string prefix, int start, int count)
        {
            await using var connection = new NpgsqlConnection(_database.AdminConnectionString);
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                INSERT INTO ktm.events (event_id, source, source_event_id, occurred_at, received_at, event_type,
                                        device_id, external_person_id, trust, payload, schema_version)
                SELECT gen_random_uuid(), 'skud', @prefix || '-' || i,
                       now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC', 'access_granted',
                       'perf-device', 'perf-person', 100, '{}'::jsonb, 1
                FROM generate_series(@start, @last) i
                """, connection);
            command.Parameters.AddWithValue("prefix", prefix);
            command.Parameters.AddWithValue("start", start);
            command.Parameters.AddWithValue("last", start + count - 1);
            await command.ExecuteNonQueryAsync();
        }

        public async Task<long> CountBoundAsync(string prefix)
        {
            await using var connection = new NpgsqlConnection(_database.AdminConnectionString);
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                SELECT count(*) FROM ktm.events e
                JOIN ktm.event_bindings_current b ON b.event_id = e.event_id AND b.occurred_at = e.occurred_at
                WHERE e.source_event_id LIKE @prefix AND b.status = 'bound'
                  AND b.employee_id = '00000000-0000-0000-0000-000000000001'
                """, connection);
            command.Parameters.AddWithValue("prefix", prefix + "-%");
            return (long)(await command.ExecuteScalarAsync())!;
        }

        public async Task<TimeSpan> OldestPendingLagAsync(string prefix)
        {
            await using var connection = new NpgsqlConnection(_database.AdminConnectionString);
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                SELECT coalesce(extract(epoch FROM ((now() AT TIME ZONE 'UTC') - min(e.received_at))), 0)::double precision
                FROM ktm.events e
                WHERE e.source_event_id LIKE @prefix AND NOT EXISTS (
                    SELECT 1 FROM ktm.event_bindings_current b
                    WHERE b.event_id = e.event_id AND b.occurred_at = e.occurred_at AND b.status = 'bound')
                """, connection);
            command.Parameters.AddWithValue("prefix", prefix + "-%");
            return TimeSpan.FromSeconds((double)(await command.ExecuteScalarAsync())!);
        }

        public async Task WaitForBoundAsync(string prefix, int count, TimeSpan timeout)
        {
            var watch = Stopwatch.StartNew();
            while (watch.Elapsed < timeout)
            {
                if (_worker.HasExited)
                    throw new InvalidOperationException($"Binding host exited with {_worker.ExitCode}. {await _stderr} {await _stdout}");
                if (await CountBoundAsync(prefix) == count) return;
                await Task.Delay(50);
            }

            throw new TimeoutException($"Expected {count} bound events for {prefix}; got {await CountBoundAsync(prefix)} after {timeout}.");
        }

        public async ValueTask DisposeAsync()
        {
            if (!_worker.HasExited) _worker.Kill(entireProcessTree: true);
            await _worker.WaitForExitAsync();
            _worker.Dispose();
            await _database.DisposeAsync();
        }
    }
}
