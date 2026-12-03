using Ktm.HostedServices;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class SkudDirectoryRegistrationTests
{
    [Theory]
    [InlineData(null, false)]
    [InlineData("false", false)]
    [InlineData("true", true)]
    public void Auto_create_requires_explicit_opt_in(string? setting, bool expected)
    {
        var settings = new Dictionary<string, string?>();
        if (setting is not null)
            settings.Add("Directory:Skud:AutoCreate", setting);

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();

        Assert.Equal(expected, SkudDirectoryRegistration.AutoCreateSkudEmployees(configuration));
    }
}
