using Ktm.Api.Authentication;
using Ktm.Identity.Application;
using Ktm.Shared;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class RulesAccessPolicyTests
{
    [Fact]
    public void RequiredPasswordChangeAndStaleTokenDoNotAdvertiseAdministrativeAccess()
    {
        var scope = new RequestAccessScope.AccessScope(Guid.NewGuid(), IdentityRoles.Admin, null, ScopeKind.All, []);

        var temporaryPassword = AuthEndpoints.DescribeRulesAccess(IdentityRoles.Admin, IdentityRoles.Admin, true, scope);
        Assert.Empty(temporaryPassword.Capabilities);
        Assert.Null(temporaryPassword.Scope);

        var staleToken = AuthEndpoints.DescribeRulesAccess(IdentityRoles.Admin, IdentityRoles.Executive, false, scope);
        Assert.Empty(staleToken.Capabilities);
        Assert.Null(staleToken.Scope);
    }
}
