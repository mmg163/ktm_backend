namespace Ktm.Binding.Application;

public sealed class PersonResolver : IPersonResolver
{
    public BindingResolution Resolve(BindingEvent bindingEvent, BindingSnapshot snapshot)
    {
        var personId = bindingEvent.ExternalPersonId?.Trim();
        var deviceId = bindingEvent.DeviceId;
        if (bindingEvent.Source == "cv" && personId == $"camera:{deviceId}")
            personId = null;

        if (!string.IsNullOrEmpty(personId))
        {
            var matches = FindIdentifiers(snapshot, bindingEvent.Source, personId, bindingEvent.OccurredAt);
            if (matches.Length == 0 && bindingEvent.Source == "cv")
                matches = FindIdentifiers(snapshot, "skud", personId, bindingEvent.OccurredAt);
            if (matches.Length == 0 && bindingEvent.Source == "1c-do")
                matches = snapshot.EmployeesByTabNumber[personId]
                    .Select(employee => employee.EmployeeId).Distinct().Order().ToArray();

            if (matches.Length == 1)
                return new BindingResolution("bound", matches[0], [], "identifier", null, "ok");
            if (matches.Length > 1)
                return new BindingResolution("ambiguous", null, matches, "identifier", null, "identifier_conflict");
        }

        if (!string.IsNullOrEmpty(deviceId))
        {
            var rule = snapshot.RulesByKey[(bindingEvent.Source, deviceId)].FirstOrDefault(item => item.IsActive
                && IsValid(item.ValidFrom, item.ValidTo, bindingEvent.OccurredAt));
            if (rule is not null)
            {
                var candidates = rule.EmployeeIds.Distinct().Order().ToArray();
                if (candidates.Length == 1)
                    return new BindingResolution("bound", candidates[0], [], "device_rule", rule.RuleId, "ok");
                if (candidates.Length > 1)
                    return new BindingResolution("ambiguous", null, candidates, "device_rule", rule.RuleId,
                        "device_multi");
            }
        }

        var reason = !string.IsNullOrEmpty(personId) ? "identifier_not_found"
            : !string.IsNullOrEmpty(deviceId) ? "device_unknown" : "no_person_id";
        return new BindingResolution("unmatched", null, [], "none", null, reason);
    }

    private static Guid[] FindIdentifiers(BindingSnapshot snapshot, string source, string externalId, DateTimeOffset at)
    {
        return snapshot.IdentifiersByKey[(source, externalId)].Where(item => IsValid(item.ValidFrom, item.ValidTo, at))
            .Select(item => item.EmployeeId).Distinct().Order().ToArray();
    }

    private static bool IsValid(DateTimeOffset from, DateTimeOffset? to, DateTimeOffset at)
    {
        return from <= at && (to is null || at < to.Value);
    }
}
