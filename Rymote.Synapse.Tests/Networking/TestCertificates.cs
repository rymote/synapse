namespace Rymote.Synapse.Tests.Networking;

using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

internal static class TestCertificates
{
    public static X509Certificate2 GenerateEphemeral(string subjectName = "CN=synapse-test")
    {
        using RSA rsa = RSA.Create(2048);
        CertificateRequest request = new(subjectName, rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);

        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(
            certificateAuthority: false,
            hasPathLengthConstraint: false,
            pathLengthConstraint: 0,
            critical: true));

        request.CertificateExtensions.Add(new X509KeyUsageExtension(
            X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment,
            critical: true));

        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            new OidCollection
            {
                new("1.3.6.1.5.5.7.3.1"), // serverAuth
                new("1.3.6.1.5.5.7.3.2")  // clientAuth
            },
            critical: false));

        SubjectAlternativeNameBuilder sanBuilder = new();
        sanBuilder.AddDnsName("localhost");
        sanBuilder.AddIpAddress(System.Net.IPAddress.Loopback);
        sanBuilder.AddIpAddress(System.Net.IPAddress.IPv6Loopback);
        request.CertificateExtensions.Add(sanBuilder.Build());

        X509Certificate2 ephemeral = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddMinutes(-1),
            DateTimeOffset.UtcNow.AddMinutes(30));

        // On Windows, SslStream cannot use in-memory ephemeral RSA keys directly (the platform
        // requires the key to be in a CNG key container). Round-tripping through PFX export/import
        // produces a cert whose private key SslStream can access on all platforms.
        byte[] pfxBytes = ephemeral.Export(X509ContentType.Pfx);
        return X509CertificateLoader.LoadPkcs12(pfxBytes, password: null,
            keyStorageFlags: X509KeyStorageFlags.Exportable);
    }
}
