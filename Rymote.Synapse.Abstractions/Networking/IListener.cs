namespace Rymote.Synapse.Networking;

public interface IListener : IAsyncDisposable
{
    IAsyncEnumerable<IConnection> AcceptAsync(CancellationToken cancellationToken);
}
