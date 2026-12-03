using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Konscious.Security.Cryptography;
using Ktm.Identity.Application;
using Microsoft.Extensions.Options;

namespace Ktm.Identity.Infrastructure;

public sealed class Argon2PasswordHasher(IOptions<LocalAuthOptions> options) : IPasswordHasher
{
    private const int SaltLength = 16;
    private const int HashLength = 32;
    private static readonly byte[] DummySalt = RandomNumberGenerator.GetBytes(SaltLength);
    private static readonly byte[] DummyHash = new byte[HashLength];

    public string Hash(string password)
    {
        var config = options.Value.Argon2;
        var salt = RandomNumberGenerator.GetBytes(SaltLength);
        var hash = Derive(password, salt, config.MemoryKiB, config.Iterations, config.Parallelism);
        try
        {
            return FormattableString.Invariant(
                $"$argon2id$v=19$m={config.MemoryKiB},t={config.Iterations},p={config.Parallelism}${Encode(salt)}${Encode(hash)}");
        }
        finally
        {
            CryptographicOperations.ZeroMemory(hash);
        }
    }

    public bool Verify(string password, string passwordHash)
    {
        var parts = passwordHash.Split('$');
        if (parts.Length != 6 || parts[0].Length != 0 || parts[1] != "argon2id" || parts[2] != "v=19")
        {
            return false;
        }

        var parameters = parts[3].Split(',');
        if (parameters.Length != 3 ||
            !ReadParameter(parameters[0], "m=", out var memory) ||
            !ReadParameter(parameters[1], "t=", out var iterations) ||
            !ReadParameter(parameters[2], "p=", out var parallelism) ||
            !HasSupportedParameters(memory, iterations, parallelism) ||
            !TryDecode(parts[4], SaltLength, out var salt) ||
            !TryDecode(parts[5], HashLength, out var hash))
        {
            return false;
        }

        try
        {
            return Matches(password, salt, hash, memory, iterations, parallelism);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(hash);
        }
    }

    public void VerifyUnknownPassword(string password)
    {
        var config = options.Value.Argon2;
        Matches(password, DummySalt, DummyHash, config.MemoryKiB, config.Iterations, config.Parallelism);
    }

    internal static bool HasSupportedParameters(int memory, int iterations, int parallelism) =>
        parallelism is >= 1 and <= 16 && iterations is >= 1 and <= 10 &&
        memory >= 8 * parallelism && memory <= 262144;

    private static bool Matches(string password, byte[] salt, byte[] expectedHash, int memory,
        int iterations, int parallelism)
    {
        var actual = Derive(password, salt, memory, iterations, parallelism);
        try
        {
            return CryptographicOperations.FixedTimeEquals(actual, expectedHash);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(actual);
        }
    }

    private static byte[] Derive(string password, byte[] salt, int memory, int iterations, int parallelism)
    {
        var passwordBytes = Encoding.UTF8.GetBytes(password);
        try
        {
            using var argon2 = new Argon2id(passwordBytes)
            {
                Salt = salt,
                MemorySize = memory,
                Iterations = iterations,
                DegreeOfParallelism = parallelism
            };
            return argon2.GetBytes(HashLength);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(passwordBytes);
        }
    }

    private static string Encode(byte[] bytes) => Convert.ToBase64String(bytes).TrimEnd('=');

    private static bool TryDecode(string value, int length, out byte[] bytes)
    {
        bytes = new byte[length];
        return value.Length == (length * 8 + 5) / 6 &&
               Convert.TryFromBase64String(value.PadRight((value.Length + 3) / 4 * 4, '='), bytes, out var written) &&
               written == length && Encode(bytes) == value;
    }

    private static bool ReadParameter(string value, string prefix, out int parameter)
    {
        parameter = 0;
        return value.StartsWith(prefix, StringComparison.Ordinal) &&
               int.TryParse(value.AsSpan(prefix.Length), NumberStyles.None, CultureInfo.InvariantCulture, out parameter);
    }
}
