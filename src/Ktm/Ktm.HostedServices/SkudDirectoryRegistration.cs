using Ktm.Directory.Infrastructure.Import;

namespace Ktm.HostedServices;

internal static class SkudDirectoryRegistration
{
    internal static void AddSkudDirectoryLinker(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddHttpClient<SkudDirectoryClient>(client =>
        {
            var address = configuration["Skud:AdapterBaseUrl"] ?? "http://localhost:8080";
            if (!Uri.TryCreate(address.TrimEnd('/') + "/", UriKind.Absolute, out var baseAddress)
                || baseAddress.Scheme is not ("http" or "https")
                || !string.IsNullOrEmpty(baseAddress.UserInfo) || !string.IsNullOrEmpty(baseAddress.Query)
                || !string.IsNullOrEmpty(baseAddress.Fragment))
                throw new InvalidOperationException("Skud:AdapterBaseUrl must be an absolute HTTP(S) base URL.");
            client.BaseAddress = baseAddress;
            client.Timeout = TimeSpan.FromSeconds(15);
        });
        services.AddScoped<SkudDirectoryLinker>();
    }

    internal static bool AutoCreateSkudEmployees(IConfiguration configuration, IHostEnvironment environment) =>
        configuration.GetValue<bool?>("Directory:Skud:AutoCreate") ?? environment.IsDevelopment();
}
