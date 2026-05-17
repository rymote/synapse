namespace Rymote.Synapse;

public interface IEventContext
{
    string TypeName { get; }
    Guid MessageId { get; }
    int Attempt { get; }
    NodeIdentity? SourceNode { get; }
    IReadOnlyDictionary<string, string> Headers { get; }
}
