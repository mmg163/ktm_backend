using Ktm.Interpretation.Application.Rules;
using Xunit;

namespace Ktm.Interpretation.Tests;

public sealed class RuleSpecificityTests
{
    [Theory]
    [InlineData("*", "*", 0)]
    [InlineData("department", "*", 1)]
    [InlineData("*", "role", 2)]
    [InlineData("department", "role", 3)]
    public void Specificity_prioritizes_role_then_department(string department, string role, int expected)
    {
        Assert.Equal(expected, RuleSpecificity.Get(new RuleScope([department], [role])));
    }
}
