using System.Text.Json;
using Ktm.Identity.Infrastructure;
using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;

namespace Ktm.Api.Rules;

internal sealed class RuleAuditWriter(TimeProvider timeProvider) : IRuleAuditWriter
{
    public async Task AppendAsync(IRuleWriteSession session, RuleAuditEntry entry, CancellationToken cancellationToken)
    {
        if (session is not RuleWriteSession writeSession || writeSession.Context.Database.CurrentTransaction is null)
        {
            throw new InvalidOperationException("Rule audit requires the active interpretation transaction.");
        }

        var before = new Dictionary<string, JsonElement?>();
        var after = new Dictionary<string, JsonElement?>();
        foreach (var change in entry.Changes)
        {
            before[change.Field] = change.Before;
            after[change.Field] = change.After;
        }

        var audit = AuditWriter.Create(timeProvider, entry.ActorId, entry.Action, "rule", entry.RuleCode,
            entry.TraceId, "succeeded");
        audit.Before = JsonSerializer.Serialize(before, JsonSerializerOptions.Web);
        audit.After = JsonSerializer.Serialize(after, JsonSerializerOptions.Web);
        await AuditWriter.AppendAsync(writeSession.Context, audit, cancellationToken);
    }
}

internal sealed class UnavailableRuleRecalcScheduler : IRuleRecalcScheduler
{
    public Task<Guid?> EnqueueAsync(IRuleWriteSession session, Guid ruleId, int revision,
        CancellationToken cancellationToken) => Task.FromResult<Guid?>(null);
}
