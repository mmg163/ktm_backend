using Ktm.Directory.Application;
using Xunit;

namespace Ktm.Directory.Tests;

public sealed class DirectoryNormalizationTests
{
    [Theory]
    [InlineData("  СЕМЁНОВ   (ДЁМИН)\tПётр  ", "семенов демин петр")]
    [InlineData("Анна-Мария, Лев.", "анна-мария лев")]
    [InlineData("( ̈ )", "")]
    public void Full_name_normalizes_yo_nonletters_spacing_and_case(string input, string expected) =>
        Assert.Equal(expected, DirectoryNormalization.FullName(input));

    [Theory]
    [InlineData(" 00058 ", "58")]
    [InlineData("000", "0")]
    [InlineData("A0058", "A0058")]
    [InlineData("", null)]
    [InlineData(null, null)]
    public void Tab_number_ignores_only_leading_zeros_and_surrounding_space(string? input, string? expected) =>
        Assert.Equal(expected, DirectoryNormalization.TabNumberForComparison(input));
}
