namespace Rymote.Synapse.Diagnostics;

using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;

public static class SynapseDiagnostics
{
    private static readonly string Version =
        typeof(SynapseDiagnostics).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
        ?? typeof(SynapseDiagnostics).Assembly.GetName().Version?.ToString()
        ?? "1.0.0";

    public static readonly ActivitySource ActivitySource =
        new(SynapseActivityNames.SourceName, Version);

    public static readonly Meter Meter =
        new(SynapseMeterNames.MeterName, Version);

    public static readonly Counter<long> PublishCount =
        Meter.CreateCounter<long>(SynapseMeterNames.PublishCount);

    public static readonly Counter<long> DispatchCount =
        Meter.CreateCounter<long>(SynapseMeterNames.DispatchCount);

    public static readonly Counter<long> DispatchFailures =
        Meter.CreateCounter<long>(SynapseMeterNames.DispatchFailures);

    public static readonly Counter<long> QueueDrops =
        Meter.CreateCounter<long>(SynapseMeterNames.QueueDrops);

    public static readonly Counter<long> DeadLetterCount =
        Meter.CreateCounter<long>(SynapseMeterNames.DeadLetterCount);

    public static readonly Histogram<double> PublishLatency =
        Meter.CreateHistogram<double>(SynapseMeterNames.PublishLatency, unit: "ms");

    public static readonly Histogram<double> DispatchLatency =
        Meter.CreateHistogram<double>(SynapseMeterNames.DispatchLatency, unit: "ms");
}
