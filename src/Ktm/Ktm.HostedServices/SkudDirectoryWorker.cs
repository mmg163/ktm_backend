using Ktm.Directory.Infrastructure.Import;

namespace Ktm.HostedServices;

internal sealed class SkudDirectoryWorker(
    IServiceScopeFactory scopes, IConfiguration configuration, IHostEnvironment environment,
    TimeProvider time, ILogger<SkudDirectoryWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMinutes(10), time);
        do
        {
            try
            {
                await using var scope = scopes.CreateAsyncScope();
                var report = await scope.ServiceProvider.GetRequiredService<SkudDirectoryLinker>()
                    .LinkAsync(SkudDirectoryRegistration.AutoCreateSkudEmployees(configuration, environment), stoppingToken);
                if (report.Issues.Any(issue => issue.Kind == "skud_fetch_failed"))
                    logger.LogWarning("SKUD directory fetch failed. Directory import run {DirectoryImportRunId}", report.Id);
            }
            catch (Exception exception) when (!(exception is OperationCanceledException && stoppingToken.IsCancellationRequested))
            {
                logger.LogError("SKUD directory run failed with {ExceptionType}", exception.GetType().Name);
            }
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }
}
