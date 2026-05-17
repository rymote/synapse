namespace Rymote.Synapse.Failure;

public interface IBackoffPolicy
{
    TimeSpan GetDelay(int attempt);
}
