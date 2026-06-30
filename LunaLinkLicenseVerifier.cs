using System;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace LunaLink;

internal static class LunaLinkLicenseVerifier
{
    private const string RsaPublicKeyPem = @"-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA0P99Fz7V848285AbMzIv
cOyqNGN241e9Zy3MvFnjn7RdyAZ9I2sD5BPNCPPEf3K9hYzdW1/6CeRuu6SQjS0h
y6suwR3DQc5C0/HtijCJdL6ZSebtJI3Rb99NSn223RQP2zNE7wk6KyyuVqVzjnTZ
xS1fcYQAR6oJBUQtPx3AWTA9F3yBBlpipcS6RDABZI4VTLaTqa/+S6FdEPgJSXYM
TF+mFmu/HqpCFl/wRhb295ViJ9h9f+uVCWk245fWvR0saKc1k0H/DABpeENq6c+p
xUtfW05d8qH/CQat9M28mMbyZc7LZ4j5ljmDLl1f2TIlBP6EM8hkLUORH7go4ZyV
iQIDAQAB
-----END PUBLIC KEY-----";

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
            var expStr = root.GetProperty("exp").GetString() ?? "";
            expiration = DateTime.Parse(expStr);

            return true;
        }
        catch
        {
            return false;
        }
    }
}
