using Microsoft.EntityFrameworkCore;

namespace Ktm.Identity.Infrastructure;

internal static class LocalUsers
{
    internal static IQueryable<UserEntity> WithLogin(IdentityDbContext db, string login) =>
        db.Database.IsRelational()
            ? db.Users.FromSqlInterpolated($"""
                SELECT * FROM ktm.users WHERE provider = 'local' AND lower(login) = lower({login})
                """)
            : db.Users.Where(user => user.Provider == "local" &&
                string.Equals(user.Login, login, StringComparison.OrdinalIgnoreCase));
}
