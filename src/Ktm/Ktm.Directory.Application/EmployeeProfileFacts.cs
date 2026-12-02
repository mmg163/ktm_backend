namespace Ktm.Directory.Application;

public sealed record EmployeeStatus(string Code, string Label, DateTimeOffset? UpdatedAt, string? Source);

public sealed record EmployeeProfileCompleteness(IReadOnlyList<string> Missing)
{
    public int Total => 8;
    public int Filled => Total - Missing.Count;
    public bool IsComplete => Missing.Count == 0;
}

public static class EmployeeProfileFacts
{
    public static EmployeeStatus GetStatus(
        bool archived, string hrStatus, DateTimeOffset hrUpdatedAt, EmployeePresenceStatus presence)
    {
        if (archived)
            return new EmployeeStatus("dismissed", "Выбыл", hrUpdatedAt, "hr");

        return hrStatus switch
        {
            "business_trip" => new EmployeeStatus("business_trip", "Командировка", hrUpdatedAt, "hr"),
            "sick" => new EmployeeStatus("sick", "На больничном", hrUpdatedAt, "hr"),
            "vacation" or "maternity" => new EmployeeStatus("vacation", "Отпуск", hrUpdatedAt, "hr"),
            _ => presence.AtWork switch
            {
                true => new EmployeeStatus("at_work", "На работе", presence.UpdatedAt, "skud"),
                false => new EmployeeStatus("absent", "Отсутствует", presence.UpdatedAt, "skud"),
                null => new EmployeeStatus("unknown", "Нет данных", presence.UpdatedAt, null)
            }
        };
    }

    public static EmployeeProfileCompleteness GetCompleteness(
        Guid? departmentId, Guid? jobRoleId, Guid? scheduleId, bool hasSkudIdentifier,
        DateOnly? hireDate, string? workplace, string? tabNumber, string? positionTitle)
    {
        var missing = new List<string>(8);
        if (!departmentId.HasValue)
            missing.Add("department");
        if (!jobRoleId.HasValue)
            missing.Add("jobRole");
        if (!scheduleId.HasValue)
            missing.Add("schedule");
        if (!hasSkudIdentifier)
            missing.Add("identifiers.skud");
        if (!hireDate.HasValue)
            missing.Add("hireDate");
        if (string.IsNullOrWhiteSpace(workplace))
            missing.Add("workplace");
        if (string.IsNullOrWhiteSpace(tabNumber))
            missing.Add("tabNumber");
        if (string.IsNullOrWhiteSpace(positionTitle))
            missing.Add("positionTitle");
        return new EmployeeProfileCompleteness(missing.AsReadOnly());
    }
}
