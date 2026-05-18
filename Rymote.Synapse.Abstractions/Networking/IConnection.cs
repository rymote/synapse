namespace Rymote.Synapse.Networking;

public interface IConnection : IAsyncDisposable
{
    NodeIdentity RemoteIdentity { get; }

    Task<IStream> OpenStreamAsync(CancellationToken cancellationToken);

    IAsyncEnumerable<IStream> AcceptStreamsAsync(CancellationToken cancellationToken);

    Task WaitForClosedAsync(CancellationToken cancellationToken);
}
