namespace Rymote.Synapse.Net.Configuration;

using System.Net.Security;
using System.Security.Cryptography.X509Certificates;

public sealed class QuicTransportOptions : NetTransportOptions
{
    public required X509Certificate2 ServerCertificate { get; set; }
    public required X509Certificate2 ClientCertificate { get; set; }
    public RemoteCertificateValidationCallback? CertificateValidationCallback { get; set; }
    public IList<string> ApplicationProtocols { get; set; } = new List<string> { "rymote-synapse/1" };
    public int MaxBidirectionalStreams { get; set; } = 256;
}
