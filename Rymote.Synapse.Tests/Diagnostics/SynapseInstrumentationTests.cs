using System.Diagnostics;
using System.Diagnostics.Metrics;
using Rymote.Synapse.Diagnostics;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Diagnostics;

public class SynapseInstrumentationTests
{
    [Fact]
    public void ActivitySource_HasCorrectNameAndVersion()
    {
        SynapseInstrumentation.ActivitySource.Name.ShouldBe(SynapseInstrumentationConstants.SourceName);
        SynapseInstrumentation.ActivitySource.Version.ShouldBe(SynapseInstrumentationConstants.SourceVersion);
    }

    [Fact]
    public void Meter_HasCorrectNameAndVersion()
    {
        SynapseInstrumentation.Meter.Name.ShouldBe(SynapseInstrumentationConstants.MeterName);
        SynapseInstrumentation.Meter.Version.ShouldBe(SynapseInstrumentationConstants.SourceVersion);
    }

    [Fact]
    public void AllCounterInstruments_AreNotNull()
    {
        SynapseInstrumentation.PublishCount.ShouldNotBeNull();
        SynapseInstrumentation.HandlerCount.ShouldNotBeNull();
        SynapseInstrumentation.ClusterSendCount.ShouldNotBeNull();
        SynapseInstrumentation.DeadLetteredCount.ShouldNotBeNull();
    }

    [Fact]
    public void AllHistogramInstruments_AreNotNull()
    {
        SynapseInstrumentation.PublishDurationMilliseconds.ShouldNotBeNull();
        SynapseInstrumentation.HandlerDurationMilliseconds.ShouldNotBeNull();
    }

    [Fact]
    public void ActivitySource_StartsActivity_WhenListenerPresent()
    {
        Activity? capturedActivity = null;

        using ActivityListener listener = new()
        {
            ShouldListenTo = source => source.Name == SynapseInstrumentationConstants.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStarted = activity => capturedActivity = activity
        };

        ActivitySource.AddActivityListener(listener);

        using Activity? started = SynapseInstrumentation.ActivitySource.StartActivity("test.smoke");

        capturedActivity.ShouldNotBeNull();
        capturedActivity!.Source.Name.ShouldBe(SynapseInstrumentationConstants.SourceName);

        started?.Stop();
    }

    [Fact]
    public void SourceName_MatchesMeterName()
    {
        SynapseInstrumentationConstants.SourceName.ShouldBe(SynapseInstrumentationConstants.MeterName);
    }
}
