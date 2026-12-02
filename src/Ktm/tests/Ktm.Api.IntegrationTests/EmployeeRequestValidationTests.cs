using System.Text.Json;
using Ktm.Api.Access;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class EmployeeRequestValidationTests
{
    private static readonly DateOnly Today = new(2026, 12, 2);

    [Fact]
    public void CreateRequiresNamesAndDepartment()
    {
        var errors = EmployeeRequestValidation.ValidateCreate(new CreateEmployeeRequest { LastName = " ", DepartmentId = Guid.Empty }, Today);

        Assert.Contains("lastName", errors.Keys);
        Assert.Contains("firstName", errors.Keys);
        Assert.Contains("departmentId", errors.Keys);
    }

    [Fact]
    public void CreateAllowsDraftWithValidNameDepartmentAndDefaultStatus()
    {
        var request = new CreateEmployeeRequest { LastName = "Employee", FirstName = "Sample", DepartmentId = Guid.NewGuid() };

        Assert.Empty(EmployeeRequestValidation.ValidateCreate(request, Today));
    }

    [Fact]
    public void CreateRejectsInvalidProfileAndRepeatedSource()
    {
        var request = new CreateEmployeeRequest
        {
            LastName = "Employee",
            FirstName = "Sample",
            DepartmentId = Guid.NewGuid(),
            HrStatus = "dismissed",
            TabNumber = new string('0', 21),
            Profile = new EmployeeProfileInput { HireDate = Today.AddYears(1).AddDays(1), WorkEmail = "not-valid" },
            Identifiers = [new("skud", "001"), new("skud", "002"), new("unknown", " ")]
        };

        var errors = EmployeeRequestValidation.ValidateCreate(request, Today);

        Assert.Contains("tabNumber", errors.Keys);
        Assert.Contains("hrStatus", errors.Keys);
        Assert.Contains("profile.hireDate", errors.Keys);
        Assert.Contains("profile.workEmail", errors.Keys);
        Assert.Contains("identifiers[1].source", errors.Keys);
        Assert.Contains("identifiers[2].source", errors.Keys);
        Assert.Contains("identifiers[2].externalId", errors.Keys);
    }

    [Fact]
    public void PatchPreservesExplicitNullAndOmissionInBothObjects()
    {
        using var json = JsonDocument.Parse("""
            {"departmentId":null,"profile":{"workPhone":null,"workplace":"Workshop"}}
            """);

        Assert.True(EmployeeRequestValidation.TryParsePatch(json.RootElement, Today, out var patch, out var errors));

        Assert.Empty(errors);
        Assert.NotNull(patch);
        Assert.Contains("departmentId", patch.Fields);
        Assert.DoesNotContain("scheduleId", patch.Fields);
        Assert.Contains("workPhone", patch.ProfileFields);
        Assert.DoesNotContain("workEmail", patch.ProfileFields);
        Assert.Null(patch.Request.DepartmentId);
        Assert.NotNull(patch.Request.Profile);
        Assert.Null(patch.Request.Profile.WorkPhone);
        Assert.Equal("Workshop", patch.Request.Profile.Workplace);
    }

    [Fact]
    public void PatchAcceptsExplicitNullProfileAsSeparateIntent()
    {
        using var json = JsonDocument.Parse("""{"profile":null}""");

        Assert.True(EmployeeRequestValidation.TryParsePatch(json.RootElement, Today, out var patch, out _));

        Assert.NotNull(patch);
        Assert.Contains("profile", patch.Fields);
        Assert.Null(patch.Request.Profile);
        Assert.Empty(patch.ProfileFields);
    }

    [Fact]
    public void PatchRejectsNullRequiredFieldsIdentifiersAndTimestampWithoutZone()
    {
        using var json = JsonDocument.Parse("""
            {"firstName":null,"isPilot":null,"identifiers":[],"expectedUpdatedAt":"2026-12-01T06:00:00"}
            """);

        Assert.False(EmployeeRequestValidation.TryParsePatch(json.RootElement, Today, out var patch, out var errors));

        Assert.Null(patch);
        Assert.Contains("firstName", errors.Keys);
        Assert.Contains("isPilot", errors.Keys);
        Assert.Contains("expectedUpdatedAt", errors.Keys);
        Assert.Contains("identifiers", errors.Keys);
    }

    [Fact]
    public void PatchAcceptsOffsetTimestamp()
    {
        using var json = JsonDocument.Parse("""{"expectedUpdatedAt":"2026-12-01T06:00:00+04:00"}""");

        Assert.True(EmployeeRequestValidation.TryParsePatch(json.RootElement, Today, out var patch, out _));

        Assert.NotNull(patch);
        Assert.Equal(new DateTimeOffset(2026, 12, 1, 2, 0, 0, TimeSpan.Zero), patch.Request.ExpectedUpdatedAt);
    }

    [Fact]
    public void PatchReportsInvalidPropertyTypeAsFieldError()
    {
        using var json = JsonDocument.Parse("""{"profile":{"hireDate":5}}""");

        Assert.False(EmployeeRequestValidation.TryParsePatch(json.RootElement, Today, out _, out var errors));

        Assert.Contains("profile.hireDate", errors.Keys);
    }

    [Fact]
    public void ArchiveAndDuplicateRequestsValidateRequiredPayload()
    {
        Assert.Contains("reason", EmployeeRequestValidation.ValidateArchive(new ArchiveEmployeeRequest(Today, null)).Keys);
        Assert.Contains("dismissedAt", EmployeeRequestValidation.ValidateArchive(new ArchiveEmployeeRequest(null, "reason")).Keys);
        Assert.Contains("duplicateOfId", EmployeeRequestValidation.ValidateDuplicate(new MarkEmployeeDuplicateRequest(Guid.Empty)).Keys);
    }
}
