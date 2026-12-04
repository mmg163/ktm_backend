using Ktm.Binding.Application;
using Xunit;

namespace Ktm.Binding.Tests;

public sealed class PersonResolverTests
{
    private static readonly DateTimeOffset At = new(2026, 12, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly Guid First = Guid.Parse("00000000-0000-0000-0000-000000000001");
    private static readonly Guid Second = Guid.Parse("00000000-0000-0000-0000-000000000002");
    private readonly PersonResolver resolver = new();

    [Fact]
    public void Resolve_IdentifierAtUpperBoundary_UsesNewPeriod()
    {
        var snapshot = Snapshot(identifiers: [
            new(First, "skud", "42", At.AddDays(-1), At),
            new(Second, "skud", "42", At, null)]);
        var result = resolver.Resolve(Event("skud", "42"), snapshot);
        Assert.Equal("bound", result.Status);
        Assert.Equal(Second, result.EmployeeId);
        Assert.Equal("identifier", result.RuleKind);
    }

    [Fact]
    public void Resolve_ConflictingIdentifiers_DoesNotUseDeviceRule()
    {
        var rule = Rule([First]);
        var snapshot = Snapshot([new(First, "cv", "42", At.AddDays(-1), null),
            new(Second, "cv", "42", At.AddDays(-1), null)], [rule]);
        var result = resolver.Resolve(Event("cv", "42", "camera"), snapshot);
        Assert.Equal("ambiguous", result.Status);
        Assert.Null(result.EmployeeId);
        Assert.Equal(new[] { First, Second }, result.CandidateEmployeeIds);
        Assert.Equal("identifier_conflict", result.Reason);
    }

    [Fact]
    public void Resolve_DuplicateIdentifierRowsForSameEmployee_BindsOnce()
    {
        var entry = new BindingIdentifier(First, "skud", "42", At.AddDays(-1), null);
        var result = resolver.Resolve(Event("skud", "42"), Snapshot([entry, entry]));
        Assert.Equal(First, result.EmployeeId);
        Assert.Equal("bound", result.Status);
    }

    [Fact]
    public void Resolve_CvPersonId_FallsBackToSkudBeforeDeviceRule()
    {
        var result = resolver.Resolve(Event("cv", "42", "camera"),
            Snapshot([new(First, "skud", "42", At.AddDays(-1), null)], [Rule([Second])]));
        Assert.Equal(First, result.EmployeeId);
        Assert.Equal("identifier", result.RuleKind);
    }

    [Fact]
    public void Resolve_UnknownIdentifier_UsesApplicableDeviceRule()
    {
        var result = resolver.Resolve(Event("cv", "unknown", "camera"), Snapshot(rules: [Rule([First])]));
        Assert.Equal("bound", result.Status);
        Assert.Equal(First, result.EmployeeId);
        Assert.Equal("device_rule", result.RuleKind);
    }

    [Fact]
    public void Resolve_CvIdentifier_TakesPrecedenceOverSkudFallback()
    {
        var snapshot = Snapshot([
            new(First, "cv", "42", At.AddDays(-1), null),
            new(Second, "skud", "42", At.AddDays(-1), null)]);
        Assert.Equal(First, resolver.Resolve(Event("cv", "42"), snapshot).EmployeeId);
    }

    [Fact]
    public void Resolve_CvCameraMarker_UsesDeviceAndReturnsAllCandidates()
    {
        var rule = Rule([Second, First]);
        var result = resolver.Resolve(Event("cv", "camera:camera", "camera"),
            Snapshot([new(First, "cv", "camera:camera", At.AddDays(-1), null)], [rule]));
        Assert.Equal("ambiguous", result.Status);
        Assert.Null(result.EmployeeId);
        Assert.Equal(new[] { First, Second }, result.CandidateEmployeeIds);
        Assert.Equal(rule.RuleId, result.RuleId);
        Assert.Equal("device_multi", result.Reason);
    }

    [Fact]
    public void Resolve_CameraWithOneEmployee_BindsByRule()
    {
        var rule = Rule([First]);
        var result = resolver.Resolve(Event("cv", null, "camera"), Snapshot(rules: [rule]));
        Assert.Equal(First, result.EmployeeId);
        Assert.Equal("device_rule", result.RuleKind);
        Assert.Equal(rule.RuleId, result.RuleId);
    }

    [Fact]
    public void Resolve_RuleAtEndOrInactive_DoesNotBind()
    {
        var rule = Rule([First]) with { ValidTo = At };
        Assert.Equal("device_unknown", resolver.Resolve(Event("cv", null, "camera"), Snapshot(rules: [rule])).Reason);
        rule = rule with { ValidTo = null, IsActive = false };
        Assert.Equal("device_unknown", resolver.Resolve(Event("cv", null, "camera"), Snapshot(rules: [rule])).Reason);
    }

    [Fact]
    public void Resolve_OneCIdentifierWithoutMapping_FindsExactTrimmedTabNumber()
    {
        var result = resolver.Resolve(Event("1c-do", " 0012 "), Snapshot(employees: [new(First, "0012")]));
        Assert.Equal(First, result.EmployeeId);
        Assert.Equal("identifier", result.RuleKind);
        Assert.Equal("identifier_not_found", resolver.Resolve(Event("1c-do", "12"), Snapshot(employees: [new(First, "0012")])).Reason);
    }

    [Fact]
    public void Resolve_IsecureLogin_BindsFromIsecureIdentifier()
    {
        var result = resolver.Resolve(Event("isecure", "login"), Snapshot([new(First, "isecure", "login", At.AddDays(-1), null)]));
        Assert.Equal(First, result.EmployeeId);
        Assert.Equal("ok", result.Reason);
    }

    [Theory]
    [InlineData("unknown", "device", "identifier_not_found")]
    [InlineData(null, "device", "device_unknown")]
    [InlineData(null, null, "no_person_id")]
    public void Resolve_WithoutMatch_ReportsReason(string? personId, string? deviceId, string expected)
    {
        var result = resolver.Resolve(Event("skud", personId, deviceId), Snapshot());
        Assert.Equal("unmatched", result.Status);
        Assert.Equal("none", result.RuleKind);
        Assert.Equal(expected, result.Reason);
        Assert.Null(result.EmployeeId);
    }

    private static BindingEvent Event(string source, string? personId, string? deviceId = null) =>
        new(Guid.NewGuid(), At, At, source, deviceId, personId);
    private static BindingDeviceRule Rule(IReadOnlyList<Guid> employees) =>
        new(Guid.NewGuid(), "cv", "camera", true, At.AddDays(-1), null, employees);
    private static BindingSnapshot Snapshot(IReadOnlyList<BindingIdentifier>? identifiers = null,
        IReadOnlyList<BindingDeviceRule>? rules = null, IReadOnlyList<BindingEmployee>? employees = null) =>
        new(identifiers ?? [], rules ?? [], employees ?? []);
}
