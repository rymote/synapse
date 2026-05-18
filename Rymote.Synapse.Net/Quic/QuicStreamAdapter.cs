namespace Rymote.Synapse.Net.Quic;

#pragma warning disable CA1416 // QUIC is platform-gated; consumers check IsSupported.

using System.Buffers;
using System.IO.Pipelines;
using System.Net.Quic;
using Rymote.Synapse.Net.Framing;
using Rymote.Synapse.Networking;

internal sealed class QuicStreamAdapter : IStream
{
    private readonly QuicStream _underlying;
    private readonly int _maxFrameSize;
    private readonly SemaphoreSlim _writerLock = new(1, 1);
    private int _disposed;

    public QuicStreamAdapter(QuicStream underlying, uint reportedId, int maxFrameSize)
    {
        _underlying = underlying;
        Id = reportedId;
        _maxFrameSize = maxFrameSize;
    }

    public uint Id { get; }

    public async Task SendAsync(
        ReadOnlyMemory<byte> frame,
        FrameKind kind,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        await _writerLock.WaitAsync(cancellationToken);
        try
        {
            ArrayBufferWriter<byte> writer = new();
            FrameCodec.WriteFrame(writer, new Frame(kind, Id, frame));
            await _underlying.WriteAsync(writer.WrittenMemory, cancellationToken);
            await _underlying.FlushAsync(cancellationToken);
        }
        finally
        {
            _writerLock.Release();
        }
    }

    public async IAsyncEnumerable<Frame> ReceiveAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        PipeReader reader = PipeReader.Create(_underlying, new StreamPipeReaderOptions(
            bufferSize: 64 * 1024,
            minimumReadSize: 4,
            leaveOpen: true));

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                ReadResult result = await reader.ReadAsync(cancellationToken);
                ReadOnlySequence<byte> buffer = result.Buffer;

                while (FrameCodec.TryReadFrame(buffer, _maxFrameSize, out Frame frame, out SequencePosition consumed))
                {
                    buffer = buffer.Slice(consumed);
                    yield return frame;
                }

                reader.AdvanceTo(buffer.Start, buffer.End);

                if (result.IsCompleted)
                {
                    yield break;
                }
            }
        }
        finally
        {
            await reader.CompleteAsync();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        try { _underlying.CompleteWrites(); } catch { }
        try { await _underlying.DisposeAsync(); } catch { }
        _writerLock.Dispose();
    }
}

#pragma warning restore CA1416
