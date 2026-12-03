using Ktm.Binding.Application;
using Ktm.Binding.Infrastructure;
using Ktm.HostedServices.Health;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;

namespace Ktm.HostedServices.Hosting;

public sealed class BindingReadiness(BindingDatabase database) : IHealthCheck
{
    private int _loaded;
    public void MarkLoaded() => Volatile.Write(ref _loaded, 1);
    public void MarkUnavailable() => Volatile.Write(ref _loaded, 0);
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        await IsReadyAsync(cancellationToken) ? HealthCheckResult.Healthy() : HealthCheckResult.Unhealthy("binding_not_ready");

    public async ValueTask<bool> IsReadyAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _loaded) == 0) return false;
        return await DatabaseProbe.RunAsync(async token =>
        {
            await using var connection = await database.DataSource.OpenConnectionAsync(token);
            await using var command = new NpgsqlCommand("SELECT 1", connection);
            await command.ExecuteScalarAsync(token);
        }, TimeSpan.FromSeconds(2), _ => { }, cancellationToken);
    }
}

public sealed class BindingWorker(
    BindingDatabase database,
    BindingProcessor processor,
    IBindingSnapshotProvider snapshots,
    BindingReadiness readiness,
    IOptions<BindingOptions> options,
    TimeProvider time,
    ILogger<BindingWorker> logger) : BackgroundService
{
    private readonly CancellationTokenSource batchAbort = new();

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        using var registration = cancellationToken.Register(batchAbort.Cancel);
        await base.StopAsync(cancellationToken);
    }

    public override void Dispose()
    {
        base.Dispose();
        batchAbort.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Binding worker registered");
        var settings = options.Value;
        var delay = TimeSpan.FromSeconds(1);
        var wasReady = false;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = await database.OpenLockConnectionAsync(stoppingToken);
                if (!await BindingProcessor.TryAcquireAsync(connection, stoppingToken))
                {
                    await Task.Delay(settings.PollInterval, time, stoppingToken);
                    continue;
                }
                await snapshots.GetSnapshotAsync(true, stoppingToken);
                readiness.MarkLoaded();
                if (!wasReady) logger.LogInformation("Binding ready");
                wasReady = true;
                delay = TimeSpan.FromSeconds(1);
                var nextGap = time.GetUtcNow();
                var nextSummary = nextGap + settings.ErrorSummaryInterval;
                while (!stoppingToken.IsCancellationRequested)
                {
                    var started = time.GetUtcNow();
                    // Finish each transaction on shutdown before accepting another page.
                    var primaryCount = await processor.ProcessPrimaryAsync(connection, settings.BatchSize, settings.SafetyLag, batchAbort.Token);
                    if (started >= nextGap)
                    {
                        var gapCount = await processor.ProcessGapAsync(connection, settings.BatchSize, settings.GapWindow, settings.SafetyLag, batchAbort.Token);
                        nextGap = gapCount == settings.BatchSize ? started : started + settings.GapScanInterval;
                    }
                    await processor.ProcessRebindAsync(connection, settings.BatchSize, batchAbort.Token);
                    if (started >= nextSummary)
                    {
                        foreach (var summary in processor.DrainSummaries())
                            logger.LogWarning("Binding unresolved group: source {Source}, reason {Reason}, events {Count}",
                                summary.Source, summary.Reason, summary.Count);
                        nextSummary = started + settings.ErrorSummaryInterval;
                    }
                    var remaining = settings.PollInterval - (time.GetUtcNow() - started);
                    if (primaryCount < settings.BatchSize && remaining > TimeSpan.Zero)
                        await Task.Delay(remaining, time, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex) when (ex is NpgsqlException or IOException or TimeoutException or InvalidOperationException)
            {
                readiness.MarkUnavailable();
                if (wasReady) logger.LogWarning("Binding not ready");
                wasReady = false;
                logger.LogWarning("Binding processing failed: {ErrorType}; retry in {DelaySeconds}s", ex.GetType().Name, delay.TotalSeconds);
                try { await Task.Delay(delay, time, stoppingToken); }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
                delay = TimeSpan.FromSeconds(Math.Min(30, delay.TotalSeconds * 2));
            }
        }
    }
}
