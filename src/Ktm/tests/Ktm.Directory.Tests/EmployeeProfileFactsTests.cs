using Ktm.Directory.Application;
using Xunit;

namespace Ktm.Directory.Tests;

public sealed class EmployeeProfileFactsTests
{
    private static readonly DateTimeOffset HrUpdated = new(2026, 12, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset PresenceUpdated = HrUpdated.AddHours(1);

    [Fact]
    public void ArchivedStatusTakesPriorityOverHrAndPresence()
    {
        var status = EmployeeProfileFacts.GetStatus(true, "vacation", HrUpdated, new EmployeePresenceStatus(true, PresenceUpdated));

        Assert.Equal(new EmployeeStatus("dismissed", "Выбыл", HrUpdated, "hr"), status);
    }

    [Theory]
    [InlineData("business_trip", "business_trip")]
    [InlineData("sick", "sick")]
    [InlineData("vacation", "vacation")]
    [InlineData("maternity", "vacation")]
    public void HrStatusTakesPriorityOverAbsence(string hrStatus, string code)
    {
        var status = EmployeeProfileFacts.GetStatus(false, hrStatus, HrUpdated, new EmployeePresenceStatus(false, PresenceUpdated));

        Assert.Equal(code, status.Code);
        Assert.Equal("hr", status.Source);
        Assert.Equal(HrUpdated, status.UpdatedAt);
    }

    [Theory]
    [InlineData(true, "at_work")]
    [InlineData(false, "absent")]
    [InlineData(null, "unknown")]
    public void PresenceSupportsWorkingAbsentAndUnknown(bool? atWork, string code)
    {
        var updatedAt = atWork.HasValue ? PresenceUpdated : (DateTimeOffset?)null;
        var status = EmployeeProfileFacts.GetStatus(false, "working", HrUpdated, new EmployeePresenceStatus(atWork, updatedAt));

        Assert.Equal(code, status.Code);
        Assert.Equal(atWork.HasValue ? "skud" : null, status.Source);
        Assert.Equal(updatedAt, status.UpdatedAt);
    }

    [Fact]
    public void CompletenessReportsOnlyMissingRequiredFields()
    {
        var completeness = EmployeeProfileFacts.GetCompleteness(Guid.NewGuid(), null, Guid.NewGuid(), false,
            DateOnly.FromDateTime(HrUpdated.DateTime), " ", "00991", "Engineer");

        Assert.Equal(["jobRole", "identifiers.skud", "workplace"], completeness.Missing);
        Assert.Equal(5, completeness.Filled);
        Assert.Equal(8, completeness.Total);
        Assert.False(completeness.IsComplete);
    }

    [Fact]
    public void CompletenessIsTrueWhenAllEightFieldsArePresent()
    {
        var completeness = EmployeeProfileFacts.GetCompleteness(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), true,
            DateOnly.FromDateTime(HrUpdated.DateTime), "Workshop", "00991", "Engineer");

        Assert.Empty(completeness.Missing);
        Assert.Equal(8, completeness.Filled);
        Assert.True(completeness.IsComplete);
    }
}
