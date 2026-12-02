using System.Globalization;
using System.Text;
using Microsoft.VisualBasic.FileIO;

namespace Ktm.Directory.Infrastructure.Import;

internal sealed record DirectoryCsvRow(string File, long Line, IReadOnlyDictionary<string, string> Fields)
{
    internal string? Optional(string name) =>
        Fields.TryGetValue(name, out var value) && !string.IsNullOrWhiteSpace(value) ? value.Trim() : null;

    internal string Required(string name) => Optional(name)
        ?? throw new InvalidDataException($"{File}:{Line}: required value is missing for {name}.");

    internal int? OptionalNumber(string name)
    {
        var value = Optional(name);
        if (value is null or "NULL" or "null" or "—" or "-")
            return null;
        return int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var number) && number > 0
            ? number : throw new InvalidDataException($"{File}:{Line}: {name} must be a positive integer.");
    }

    internal int RequiredNumber(string name) => OptionalNumber(name)
        ?? throw new InvalidDataException($"{File}:{Line}: positive number is required for {name}.");
}

internal static class DirectoryCsvReader
{
    internal static IReadOnlyList<DirectoryCsvRow> Read(string path, params string[] requiredColumns)
    {
        var encoding = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
        using var stream = File.OpenRead(path);
        string header;
        using (var reader = new StreamReader(stream, encoding, true, leaveOpen: true))
            header = reader.ReadLine() ?? throw new InvalidDataException($"{Path.GetFileName(path)}: header is missing.");

        stream.Position = 0;
        using var csv = new TextFieldParser(stream, encoding, detectEncoding: true);
        csv.SetDelimiters(header.Contains('\t') ? "\t" : ";");
        csv.HasFieldsEnclosedInQuotes = true;
        csv.TrimWhiteSpace = true;
        var file = Path.GetFileName(path);
        try
        {
            var columns = csv.ReadFields();
            if (columns is null || columns.Distinct(StringComparer.OrdinalIgnoreCase).Count() != columns.Length
                || requiredColumns.Except(columns, StringComparer.OrdinalIgnoreCase).Any())
                throw new InvalidDataException($"{file}: unexpected or duplicate column headers.");

            var rows = new List<DirectoryCsvRow>();
            while (!csv.EndOfData)
            {
                var line = csv.LineNumber;
                var values = csv.ReadFields();
                if (values is null || values.All(string.IsNullOrWhiteSpace))
                    continue;
                if (values.Length > columns.Length)
                    throw new InvalidDataException($"{file}:{line}: more values than column headers.");
                var fields = columns.Select((column, i) => (column, value: i < values.Length ? values[i] : string.Empty))
                    .ToDictionary(item => item.column, item => item.value, StringComparer.OrdinalIgnoreCase);
                rows.Add(new DirectoryCsvRow(file, line, fields));
            }
            return rows;
        }
        catch (MalformedLineException exception)
        {
            throw new InvalidDataException($"{file}:{exception.LineNumber}: invalid CSV row.");
        }
    }
}
