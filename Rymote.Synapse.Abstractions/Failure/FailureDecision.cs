namespace Rymote.Synapse.Failure;

public enum FailureDecision
{
    Retry,
    DeadLetter,
    Drop,
    Rethrow
}
