namespace Rymote.Synapse.Persistence;

public sealed class LogStorageException : Exception
{
    public LogStorageException(string message) : base(message) { }
    public LogStorageException(string message, Exception innerException) : base(message, innerException) { }
}
