namespace Rymote.Synapse.Networking;

using System.Net;

public interface ITransport
{
    Task<IListener> ListenAsync(EndPoint endPoint, CancellationToken cancellationToken);
    Task<IConnection> ConnectAsync(EndPoint endPoint, CancellationToken cancellationToken);
}
