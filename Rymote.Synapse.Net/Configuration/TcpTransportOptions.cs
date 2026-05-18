namespace Rymote.Synapse.Net.Configuration;

using System.Net.Security;
using System.Security.Cryptography.X509Certificates;

public sealed class TcpTransportOptions : NetTransportOptions
{
    public required X509Certificate2 ServerCertificate { get; set; }
    public required X509Certificate2 ClientCertificate { get; set; }
    public RemoteCertificateValidationCallback? CertificateValidationCallback { get; set; }
    public bool NoDelay { get; set; } = true;
}
