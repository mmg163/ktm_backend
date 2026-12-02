using System.Text.Json;
using System.Text.Json.Serialization;
using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Options;

namespace Ktm.Api.Access;

internal sealed class CameraOptions
{
    public string BaseUrl { get; set; } = "https://193.124.67.84:9051";
    public int CacheSeconds { get; set; } = 60;
}

internal sealed class CvCameraDirectory(
    DirectoryDbContext directory, HttpClient client, IMemoryCache cache, IOptions<CameraOptions> options) : ICameraDirectory
{
    public async Task<EmployeeCamera> GetAsync(Guid employeeId, CancellationToken cancellationToken)
    {
        var externalId = await directory.EmployeeIdentifiers
            .Where(item => item.EmployeeId == employeeId && item.Source == "cv" && item.ValidTo == null)
            .Select(item => item.ExternalId).FirstOrDefaultAsync(cancellationToken);
        if (externalId is null)
            return new EmployeeCamera(false, null, false);

        try
        {
            var streams = await cache.GetOrCreateAsync(
                ("cv-camera-streams", client.BaseAddress), async entry =>
                {
                    entry.AbsoluteExpirationRelativeToNow = TimeSpan.FromSeconds(options.Value.CacheSeconds);
                    return await client.GetFromJsonAsync<CameraStream[]>("cv/camera-streams", cancellationToken)
                        ?? throw new JsonException("Missing camera stream list.");
                });

            var stream = streams?.FirstOrDefault(item =>
                item.EmployeeId.ValueKind is JsonValueKind.String or JsonValueKind.Number &&
                item.EmployeeId.ToString() == externalId &&
                Uri.TryCreate(item.StreamUrl, UriKind.Absolute, out var address) &&
                address.Scheme is "http" or "https");
            return new EmployeeCamera(stream is not null, stream?.StreamUrl, false);
        }
        catch (Exception exception) when (exception is HttpRequestException or JsonException ||
                                          exception is OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            return new EmployeeCamera(false, null, true);
        }
    }

    private sealed record CameraStream(
        [property: JsonPropertyName("employee_id")] JsonElement EmployeeId,
        [property: JsonPropertyName("stream-url")] string? StreamUrl);
}
