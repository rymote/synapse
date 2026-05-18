namespace Rymote.Synapse.Networking;

public interface IStream : IAsyncDisposable
{
    uint Id { get; }

    Task SendAsync(
        ReadOnlyMemory<byte> frame,
        FrameKind kind,
        CancellationToken cancellationToken);

    IAsyncEnumerable<Frame> ReceiveAsync(CancellationToken cancellationToken);
}
