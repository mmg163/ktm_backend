using Ktm.Directory.Application;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Ktm.Directory.Infrastructure;

public static class DirectoryServiceRegistration
{
    public static IServiceCollection AddDirectoryServices(this IServiceCollection services, Action<DirectoryScheduleOptions> configureSchedule)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.AddOptions<DirectoryScheduleOptions>().Configure(configureSchedule)
            .Validate(options => options.StartTime != options.EndTime && options.Workdays is { Length: > 0 }
                && options.Workdays.All(day => day is >= 1 and <= 7) && options.Workdays.Distinct().Count() == options.Workdays.Length,
                "Directory:DefaultSchedule requires distinct weekdays 1 to 7 and different start and end times.")
            .ValidateOnStart();

        services.AddScoped<IDepartmentRepository, DepartmentRepository>();
        services.AddScoped<IEmployeeDirectory, EmployeeDirectory>();
        services.AddScoped<IEmployeeIdentifierService, EmployeeIdentifierService>();
        return services;
    }
}
