using System.Text;

namespace Ktm.Directory.Application;

public static class DirectoryNormalization
{
    public static string FullName(string fullName)
    {
        var normalized = new StringBuilder(fullName.Length);
        var pendingSpace = false;
        foreach (var character in fullName.Normalize(NormalizationForm.FormC))
        {
            if (!char.IsLetterOrDigit(character) && character != '-')
            {
                pendingSpace = normalized.Length > 0;
                continue;
            }

            if (pendingSpace)
            {
                normalized.Append(' ');
                pendingSpace = false;
            }
            var lower = char.ToLowerInvariant(character);
            normalized.Append(lower == 'ё' ? 'е' : lower);
        }
        return normalized.ToString();
    }

    public static string? TabNumberForComparison(string? tabNumber)
    {
        var value = tabNumber?.Trim();
        if (string.IsNullOrEmpty(value))
            return null;

        var withoutZeros = value.TrimStart('0');
        return withoutZeros.Length == 0 ? "0" : withoutZeros;
    }

    public static string ExternalId(string externalId) => externalId.Trim();

    public static bool IsIdentifierSource(string source) => source is "skud" or "cv" or "1c-do" or "isecure";
}
