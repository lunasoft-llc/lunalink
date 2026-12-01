using System;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace LunaLink;

internal static class LunaLinkLicenseVerifier
{
    private const string RsaPublicKeyPem = @"-----BEGIN RSA PUBLIC KEY-----
MIIBCgKCAQEAn36Vhk0QawYuywlMrVuALqKCmhmPF75Ggodd5KVWRsoNSEX4ei93
JhxU1bZcZO7olFRVXX4sG/ffD+OiUcsi2zpdxNyrOdAx3gLGvSRcSuvO7p6Cw12s
phPJucCx5TPbA5I4q7NUiiPGp8Wirm1l55kf5+GGo9CxANn03HkMrABlawoTFLjW
2CHpoHaqqEoVJsrpf5e3xXEWDRqE45I0b0yTGRNRdXxYxNDBqZaFOGiqwNNkBsxj
Z7qVtTrh9B5/dRl2QCt9vK3+DgnZG6U4skABQXFNUsIHcCJ3ysNAwczpJWn6NvZ
24wbB7LzCQEACSv5NzR3LCy8E06gYbxWEQIDAQAB
-----END RSA PUBLIC KEY-----";

    public static bool VerifyLicense(string? licenseKey, out string product, out DateTime expiration)
    {
        product = "";
        expiration = DateTime.MinValue;

        if (string.IsNullOrWhiteSpace(licenseKey) || !licenseKey.StartsWith("LUNA-RSA."))
            return false;

        try
        {
            var parts = licenseKey.Split('.');
            if (parts.Length != 3)
                return false;

            var payloadBase64 = parts[1];
            var signatureBase64 = parts[2];

            var payloadBytes = Convert.FromBase64String(payloadBase64);
            var signatureBytes = Convert.FromBase64String(signatureBase64);

            using var rsa = RSA.Create();
            rsa.ImportFromPem(RsaPublicKeyPem);

            bool isValid = rsa.VerifyData(
                payloadBytes,
                signatureBytes,
                HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1);

            if (!isValid)
                return false;

            var json = Encoding.UTF8.GetString(payloadBytes);
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            product = root.GetProperty("prod").GetString() ?? "";
            expiration = ParseExpiration(root.GetProperty("exp").GetString() ?? "");

            return true;
        }
        catch
        {
            return false;
        }
    }

    // The expiry is compared against DateTime.UtcNow, so it must be parsed independently of the
    // machine culture (e.g. az-AZ or ru-RU swap day and month) and normalised to UTC.
    internal static DateTime ParseExpiration(string value) =>
        DateTime.Parse(value, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);
}
