using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;

namespace Ktm.HostedServices;

internal sealed class InterpretationService(
    IServiceScopeFactory scopes, RuleSet ruleSet, TimeProvider time, IConfiguration configuration,
    ILogger<InterpretationService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var pollSeconds = configuration.GetValue<int?>("Interpretation:Rules:PollSec") ?? 3;
        if (pollSeconds <= 0)
            throw new InvalidOperationException("Interpretation:Rules:PollSec must be positive.");
        var zoneId = configuration["Interpretation:WorkplaceTimeZone"] ?? "Europe/Samara";
        var zone = TimeZoneInfo.FindSystemTimeZoneById(zoneId);
        logger.LogInformation("Interpretation worker registered");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = scopes.CreateScope();
                var source = scope.ServiceProvider.GetRequiredService<RuleSetSource>();
                var localDate = DateOnly.FromDateTime(TimeZoneInfo.ConvertTime(time.GetUtcNow(), zone).DateTime);
                await ruleSet.RefreshAsync(source, localDate, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Interpretation rules could not be refreshed; retaining the last successful snapshot");
            }

            await Task.Delay(TimeSpan.FromSeconds(pollSeconds), time, stoppingToken);
        }
    }
}
