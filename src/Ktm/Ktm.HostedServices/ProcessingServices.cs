namespace Ktm.HostedServices;

internal sealed class InterpretationService(ILogger<InterpretationService> logger) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Interpretation worker registered");
        return Task.Delay(Timeout.Infinite, stoppingToken);
    }
}
