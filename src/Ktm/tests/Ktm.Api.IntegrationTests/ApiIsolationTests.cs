using Microsoft.Extensions.DependencyInjection;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Hosting;
using Xunit;
using System.Net;
using Microsoft.AspNetCore.Hosting;

namespace Ktm.Api.IntegrationTests;

public sealed class ApiIsolationTests
{
    [Fact]
    public void PublicApiStartsWithoutBackgroundProcessing()
    {
        using var factory = new WebApplicationFactory<Program>();
        using var client = factory.CreateClient();
        var names = factory.Services.GetServices<IHostedService>().Select(service => service.GetType().Name).ToArray();
        Assert.DoesNotContain("DataSaverWorker", names);
        Assert.DoesNotContain("BindingService", names);
        Assert.DoesNotContain("InterpretationService", names);
    }

    [Fact]
    public async Task MissingIdentityConfigurationLeavesExistingRoutesAvailable()
    {
        using var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder => builder.UseEnvironment("Development"));
        using var client = factory.CreateClient();
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/openapi/v1.json")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/v1/auth/me")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/v1/admin/users")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/v1/admin/audit")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/v1/directory/employees")).StatusCode);
    }

    [Fact]
    public void IdentityRequiresDatabaseConfigurationAtStartup()
    {
        using var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.UseEnvironment("Test");
            builder.UseSetting("Identity:Providers", "fake");
        });
        var exception = Assert.Throws<InvalidOperationException>(() => factory.CreateClient());
        Assert.Contains("Ktm:Api:Postgres", exception.Message);
    }
}
