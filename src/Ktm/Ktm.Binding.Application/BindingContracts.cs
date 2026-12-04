namespace Ktm.Binding.Application;

public sealed record BindingEvent(
    Guid EventId,
    DateTimeOffset OccurredAt,
    DateTimeOffset ReceivedAt,
    string Source,
    string? DeviceId,
    string? ExternalPersonId);

public sealed record BindingIdentifier(
    Guid EmployeeId,
    string Source,
    string ExternalId,
    DateTimeOffset ValidFrom,
    DateTimeOffset? ValidTo);

public sealed record BindingDeviceRule(
    Guid RuleId,
    string Source,
    string DeviceId,
    bool IsActive,
    DateTimeOffset ValidFrom,
    DateTimeOffset? ValidTo,
    IReadOnlyList<Guid> EmployeeIds);

public sealed record BindingEmployee(Guid EmployeeId, string? TabNumber);

public sealed record BindingSnapshot(
    IReadOnlyList<BindingIdentifier> Identifiers,
    IReadOnlyList<BindingDeviceRule> DeviceRules,
    IReadOnlyList<BindingEmployee> Employees)
{
    public ILookup<(string Source, string ExternalId), BindingIdentifier> IdentifiersByKey { get; } =
        Identifiers.ToLookup(item => (item.Source, item.ExternalId));

    public ILookup<(string Source, string DeviceId), BindingDeviceRule> RulesByKey { get; } =
        DeviceRules.ToLookup(item => (item.Source, item.DeviceId));

    public ILookup<string, BindingEmployee> EmployeesByTabNumber { get; } =
        Employees.Where(item => item.TabNumber is not null).ToLookup(item => item.TabNumber!.Trim());
}

public sealed record BindingResolution(
    string Status,
    Guid? EmployeeId,
    IReadOnlyList<Guid> CandidateEmployeeIds,
    string RuleKind,
    Guid? RuleId,
    string Reason);

public interface IPersonResolver
{
    BindingResolution Resolve(BindingEvent bindingEvent, BindingSnapshot snapshot);
}

public interface IBindingSnapshotProvider
{
    Task<BindingSnapshot> GetSnapshotAsync(bool forceRefresh, CancellationToken cancellationToken);
}
