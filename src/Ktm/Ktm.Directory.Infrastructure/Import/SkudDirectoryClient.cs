using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json.Serialization;

namespace Ktm.Directory.Infrastructure.Import;

public sealed class SkudDirectoryClient(HttpClient client)
{
    internal async Task<IReadOnlyList<SkudDirectoryPerson>> ReadAllAsync(CancellationToken cancellationToken)
    {
        const int pageSize = 1000;
        var people = new Dictionary<int, SkudDirectoryPerson>();
        var offset = 0;
        while (true)
        {
            var uri = $"api/v1/employees?include_dismissed=true&sort=employee_id&limit={pageSize}&offset={offset.ToString(CultureInfo.InvariantCulture)}";
            using var response = await ReadPageAsync(uri, cancellationToken);
            response.EnsureSuccessStatusCode();
            var page = await response.Content.ReadFromJsonAsync<SkudDirectoryPage>(cancellationToken)
                ?? throw new InvalidDataException("SKUD directory returned an empty page.");
            if (page.Pagination is null || page.Items is null || page.Pagination.Offset != offset
                || page.Pagination.Total < 0 || page.Items.Count > pageSize
                || (page.Items.Count == 0 && offset < page.Pagination.Total))
                throw new InvalidDataException("SKUD directory returned invalid pagination.");

            foreach (var person in page.Items)
            {
                if (person.EmployeeId <= 0 || !people.TryAdd(person.EmployeeId, person))
                    throw new InvalidDataException("SKUD directory returned an invalid or repeated employee ID.");
            }
            offset = checked(offset + page.Items.Count);
            if (offset >= page.Pagination.Total || page.Items.Count == 0)
                return people.Values.ToArray();
        }
    }

    private async Task<HttpResponseMessage> ReadPageAsync(string uri, CancellationToken cancellationToken)
    {
        const int attempts = 3;
        for (var attempt = 1; attempt < attempts; attempt++)
        {
            try
            {
                var response = await client.GetAsync(uri, cancellationToken);
                if (response.StatusCode is not (HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests)
                    && (int)response.StatusCode < 500)
                    return response;
                response.Dispose();
            }
            catch (HttpRequestException)
            {
                // Transport failures are retried with bounded backoff.
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                // HttpClient's per-attempt timeout does not cancel the caller.
            }
            await Task.Delay(TimeSpan.FromMilliseconds(200 * attempt), cancellationToken);
        }
        return await client.GetAsync(uri, cancellationToken);
    }

    private sealed record SkudDirectoryPage(List<SkudDirectoryPerson>? Items, SkudPageDetails? Pagination);
    private sealed record SkudPageDetails(int Offset, int Total);
}

internal sealed record SkudDirectoryPerson(
    [property: JsonPropertyName("employee_id")] int EmployeeId,
    [property: JsonPropertyName("tab_number")] string? TabNumber,
    [property: JsonPropertyName("full_name")] string? FullName,
    [property: JsonPropertyName("last_name")] string? LastName,
    [property: JsonPropertyName("first_name")] string? FirstName,
    [property: JsonPropertyName("middle_name")] string? MiddleName,
    SkudDirectoryLabel? Department, SkudDirectoryLabel? Position,
    [property: JsonPropertyName("is_dismissed")] bool IsDismissed,
    [property: JsonPropertyName("is_archived")] bool IsArchived);

internal sealed record SkudDirectoryLabel(int Id, string? Name);
