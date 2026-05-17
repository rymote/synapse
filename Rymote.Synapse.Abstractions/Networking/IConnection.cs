namespace Rymote.Synapse.Networking;

public interface IConnection : IAsyncDisposable
{
    NodeIdentity RemoteIdentity { get; }

    Task SendAsync(
        ReadOnlyMemory<byte> frame,
        FrameKind kind,
        CancellationToken cancellationToken);

    IAsyncEnumerable<Frame> ReceiveAsync(CancellationToken cancellationToken);
}
