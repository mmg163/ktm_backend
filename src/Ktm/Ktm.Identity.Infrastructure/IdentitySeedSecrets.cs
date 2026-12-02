namespace Ktm.Identity.Infrastructure;

internal static class IdentitySeedSecrets
{
    internal static async Task<string?> ReadAsync(string name, string? filePath, CancellationToken cancellationToken)
    {
        var environment = Environment.GetEnvironmentVariable($"Identity__Seed__{name}");
        if (string.IsNullOrWhiteSpace(filePath)) return environment;
        if (!string.IsNullOrEmpty(environment))
            throw new InvalidOperationException($"Configure either Identity:Seed:{name} or Identity:Seed:{name}_FILE.");
        try
        {
            var secret = await File.ReadAllTextAsync(filePath, cancellationToken);
            return secret.TrimEnd('\r', '\n');
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException)
        {
            throw new InvalidOperationException($"Unable to read Identity:Seed:{name}_FILE.");
        }
    }
}
