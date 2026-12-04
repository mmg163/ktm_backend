using Ktm.Binding.Infrastructure;
using Ktm.Directory.Infrastructure;
using Ktm.HostedServices;
using Ktm.HostedServices.Admin;
using Ktm.HostedServices.Health;
using Ktm.Identity.Infrastructure;
using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Npgsql;

try
{
    var probe = Host.CreateApplicationBuilder(args);
    bool dataSaver = probe.Configuration.GetValue<bool?>("HostedServices:DataSaver:Enabled") ?? true;
    if (dataSaver)
    {
        var builder = WebApplication.CreateBuilder(args);
        builder.Services.AddDataSaver(builder.Configuration);
        builder.Services.AddDbContext<IdentityDbContext>((services, options) =>
            options.UseNpgsql(services.GetRequiredService<NpgsqlDataSource>()));
        builder.Services.AddIdentitySessionReader();
        builder.Services.AddReprocessingAuthorization(builder.Configuration);
        AddCoreWorkers(builder.Services, builder.Configuration);
        var app = builder.Build();
        app.Services.GetRequiredService<IStartupValidator>().Validate();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapDataSaverHealth();
        app.MapAdmin();
        app.MapAdminUi();
        await app.RunAsync();
    }
    else
    {
        probe.Services.AddSingleton(TimeProvider.System);
        AddCoreWorkers(probe.Services, probe.Configuration);
        using var host = probe.Build();
        host.Services.GetService<IStartupValidator>()?.Validate();
        await host.RunAsync();
    }
    return Environment.ExitCode;
}
catch (Exception ex) when (StartupErrors.TryDescribe(ex, out var description))
{
    await Console.Error.WriteLineAsync(description);
    return StartupErrors.ConfigExitCode;
}

static void AddCoreWorkers(IServiceCollection services, IConfiguration configuration)
{
    if (configuration.GetValue<bool>("HostedServices:Binding:Enabled"))
    {
        services.AddBindingWorker(configuration);
    }
    if (configuration.GetValue<bool>("HostedServices:Directory:Enabled"))
    {
        services.AddModuleDatabase<DirectoryDbContext>(configuration, "Ktm:Directory:Postgres");
        services.AddDirectoryServices(options => configuration.GetSection("Directory:DefaultSchedule").Bind(options));
        services.AddSkudDirectoryLinker(configuration);
        services.AddHostedService<SkudDirectoryWorker>();
    }
    if (configuration.GetValue<bool>("HostedServices:Interpretation:Enabled"))
    {
        services.AddModuleDatabase<InterpretationDbContext>(configuration, "Ktm:Interpretation:Postgres");
        services.AddSingleton<RuleSet>();
        services.AddSingleton<IRuleSet>(provider => provider.GetRequiredService<RuleSet>());
        services.AddScoped<RuleSetSource>();
        services.AddHostedService<InterpretationService>();
    }
}

namespace Ktm.HostedServices
{
    public partial class Program;
}
