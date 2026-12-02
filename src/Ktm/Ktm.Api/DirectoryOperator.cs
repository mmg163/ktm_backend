using System.Text.Json;
using Ktm.Directory.Infrastructure.Import;
using Ktm.Shared;
using Ktm.HostedServices;
using Microsoft.Extensions.Options;

namespace Ktm.Api;

internal static class DirectoryOperator
{
    internal static async Task RunLinkAsync(IServiceProvider services, IConfiguration configuration, IHostEnvironment environment,
        string[] arguments, CancellationToken cancellationToken)
    {
        if (arguments.Length != 1)
        {
            Console.Error.WriteLine("Usage: --link-skud");
            Environment.ExitCode = 1;
            return;
        }

        await using var scope = services.CreateAsyncScope();
        var report = await scope.ServiceProvider.GetRequiredService<SkudDirectoryLinker>()
            .LinkAsync(SkudDirectoryRegistration.AutoCreateSkudEmployees(configuration, environment), cancellationToken);
        Console.WriteLine(JsonSerializer.Serialize(report, new JsonSerializerOptions(JsonSerializerDefaults.Web)));
        if (report.Issues.Any(issue => issue.Kind == "skud_fetch_failed"))
            Environment.ExitCode = 1;
    }

    internal static async Task RunImportAsync(IServiceProvider services, IConfiguration configuration, string[] arguments,
        CancellationToken cancellationToken)
    {
        try
        {
            var folder = configuration["Directory:Seed:Path"];
            string? pilotFile = null;
            var dryRun = false;
            for (var index = 1; index < arguments.Length; index++)
            {
                switch (arguments[index])
                {
                    case "--path" when index + 1 < arguments.Length: folder = arguments[++index]; break;
                    case "--pilot-file" when index + 1 < arguments.Length: pilotFile = arguments[++index]; break;
                    case "--dry-run": dryRun = true; break;
                    default: throw new ArgumentException("Usage: import-directory --path <folder> [--pilot-file <file>] [--dry-run].");
                }
            }

            if (string.IsNullOrWhiteSpace(folder))
                throw new ArgumentException("A CSV directory is required via --path or Directory__Seed__Path.");

            var section = configuration.GetSection("Identity:Seed:DemoEmployees");
            var demoEmployees = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var assignment in (section.Value ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                var parts = assignment.Split('=', 2, StringSplitOptions.TrimEntries);
                if (parts.Length != 2 || parts.Any(string.IsNullOrWhiteSpace))
                    throw new ArgumentException("Identity__Seed__DemoEmployees must contain comma-separated login=personnel-number pairs.");
                demoEmployees[parts[0]] = parts[1];
            }
            foreach (var child in section.GetChildren())
                if (child.Value is { Length: > 0 } number)
                    demoEmployees[child.Key] = number;
            if (demoEmployees.Keys.Any(login => !login.StartsWith("demo.", StringComparison.OrdinalIgnoreCase)))
                throw new ArgumentException("Identity__Seed__DemoEmployees can only reference demo accounts.");

            await using var scope = services.CreateAsyncScope();
            var provider = scope.ServiceProvider;
            var offset = TimeSpan.FromMinutes(provider.GetRequiredService<IOptions<TimeOptions>>().Value.UtcOffsetMinutes);
            var report = await provider.GetRequiredService<DirectoryImportService>()
                .ImportAsync(folder, pilotFile, dryRun, offset, demoEmployees, cancellationToken);
            Console.WriteLine(JsonSerializer.Serialize(report, new JsonSerializerOptions(JsonSerializerDefaults.Web)));
        }
        catch (Exception exception) when (exception is ArgumentException or IOException or InvalidDataException)
        {
            Console.Error.WriteLine(exception.Message);
            Environment.ExitCode = 1;
        }
    }
}
