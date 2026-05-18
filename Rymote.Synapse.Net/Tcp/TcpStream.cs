namespace Rymote.Synapse.Net.Tcp;

using System.Threading.Channels;
using Rymote.Synapse.Networking;

internal sealed class TcpStream : IStream
{
    private readonly TcpConnection _connection;
    private readonly Channel<Frame> _inbound;
    private int _disposed;

    public TcpStream(TcpConnection connection, uint id, int receiveBufferCapacity)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        Id = id;
        _inbound = Channel.CreateBounded<Frame>(new BoundedChannelOptions(receiveBufferCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true,
            AllowSynchronousContinuations = false
        });
    }

    public uint Id { get; }

    public Task SendAsync(
        ReadOnlyMemory<byte> frame,
        FrameKind kind,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
        return _connection.WriteFrameAsync(kind, Id, frame, cancellationToken);
    }

    public IAsyncEnumerable<Frame> ReceiveAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
        return _inbound.Reader.ReadAllAsync(cancellationToken);
    }

    public bool TryEnqueueInbound(Frame frame)
    {
        if (Volatile.Read(ref _disposed) == 1)
        {
            return false;
        }
        return _inbound.Writer.TryWrite(frame);
    }

    public void CompleteInbound()
    {
        _inbound.Writer.TryComplete();
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return ValueTask.CompletedTask;
        }
        CompleteInbound();
        _connection.OnStreamDisposed(Id);
        return ValueTask.CompletedTask;
    }
}
