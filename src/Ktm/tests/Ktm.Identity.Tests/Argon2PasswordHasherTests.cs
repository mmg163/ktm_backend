using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.Extensions.Options;
using Xunit;

namespace Ktm.Identity.Tests;

public sealed class Argon2PasswordHasherTests
{
    [Fact]
    public void Hash_uses_fresh_salts_and_verifies_using_saved_parameters()
    {
        const string password = "an example password";
        var old = new Argon2PasswordHasher(Options.Create(new LocalAuthOptions
        {
            Argon2 = new Argon2Options { MemoryKiB = 1024, Iterations = 1, Parallelism = 2 }
        }));
        var current = new Argon2PasswordHasher(Options.Create(new LocalAuthOptions()));
        var hash = old.Hash(password);

        Assert.StartsWith("$argon2id$v=19$m=1024,t=1,p=2$", hash);
        Assert.NotEqual(hash.Split('$')[4], old.Hash(password).Split('$')[4]);
        Assert.True(current.Verify(password, hash));
        Assert.False(current.Verify("wrong password", hash));
        Assert.StartsWith("$argon2id$v=19$m=19456,t=2,p=1$", current.Hash(password));
    }

    [Fact]
    public void Verify_rejects_malformed_and_unsupported_phc_values()
    {
        var hasher = new Argon2PasswordHasher(Options.Create(new LocalAuthOptions
        {
            Argon2 = new Argon2Options { MemoryKiB = 1024, Iterations = 1 }
        }));
        const string password = "an example password";
        var hash = hasher.Hash(password);

        Assert.False(hasher.Verify(password, ""));
        Assert.False(hasher.Verify(password, hash.Replace("v=19", "v=16", StringComparison.Ordinal)));
        Assert.False(hasher.Verify(password, hash.Replace("m=1024", "m=999999999", StringComparison.Ordinal)));
        Assert.False(hasher.Verify(password, hash[..^1] + "!"));
    }

    [Fact]
    public void Local_password_policy_rejects_short_passwords_and_case_insensitive_login_matches()
    {
        var policy = new LocalAuthOptions { MinPasswordLength = 12 };

        Assert.False(policy.IsValidPassword("Local-user-1", "valid-short"));
        Assert.False(policy.IsValidPassword("Local-user-1", "LOCAL-USER-1"));
        Assert.True(policy.IsValidPassword("Local-user-1", "new-password"));
    }
}
