namespace Ktm.Interpretation.Application.Rules;

public static class RuleSpecificity
{
    public static int Get(RuleScope scope)
    {
        var allRoles = IsWildcard(scope.RoleIds!);
        var allDepartments = IsWildcard(scope.DepartmentIds!);
        return (allRoles ? 0 : 2) + (allDepartments ? 0 : 1);
    }

    private static bool IsWildcard(IReadOnlyList<string> values) =>
        values.Count == 1 && values[0] == "*";
}
