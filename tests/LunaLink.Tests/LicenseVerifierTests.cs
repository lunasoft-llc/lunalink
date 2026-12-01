using System.Globalization;
using FluentAssertions;

namespace LunaLink.Tests;

public sealed class LicenseVerifierTests
{
    [Theory]
    [InlineData("az-AZ")]
    [InlineData("ru-RU")]
    [InlineData("en-US")]
    public void ParseExpiration_IsIndependentOfMachineCulture(string culture)
    {
        var original = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = new CultureInfo(culture);

            var expiration = LunaLinkLicenseVerifier.ParseExpiration("03/01/2027");

            expiration.Should().Be(new DateTime(2027, 3, 1, 0, 0, 0, DateTimeKind.Utc));
        }
        finally
        {
            CultureInfo.CurrentCulture = original;
        }
    }

    [Fact]
    public void ParseExpiration_ReturnsUtc()
    {
        var expiration = LunaLinkLicenseVerifier.ParseExpiration("2027-03-01T04:00:00+04:00");

        expiration.Kind.Should().Be(DateTimeKind.Utc);
        expiration.Should().Be(new DateTime(2027, 3, 1, 0, 0, 0, DateTimeKind.Utc));
    }
}
