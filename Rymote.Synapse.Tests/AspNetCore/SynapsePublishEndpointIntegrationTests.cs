using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Rymote.Synapse.AspNetCore;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.AspNetCore;

public class SynapsePublishEndpointIntegrationTests
{
    public sealed record SampleEvent(string Message);

    [Fact]
    public async Task Post_ValidPayload_Returns202AndPublishes()
    {
        ISynapseBus busSubstitute = Substitute.For<ISynapseBus>();

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(busSubstitute);
        builder.Services.AddRouting();

        await using WebApplication application = builder.Build();
        application.MapSynapsePublish<SampleEvent>("/publish/sample");

        await application.StartAsync(TestContext.Current.CancellationToken);

        HttpClient client = application.GetTestClient();

        HttpResponseMessage response = await client.PostAsJsonAsync(
            "/publish/sample",
            new SampleEvent("hello"),
            TestContext.Current.CancellationToken);

        response.StatusCode.ShouldBe(HttpStatusCode.Accepted);
        await busSubstitute.Received(1).PublishAsync(
            Arg.Is<SampleEvent>(eventPayload => eventPayload.Message == "hello"),
            Arg.Any<PublishOptions?>(),
            Arg.Any<CancellationToken>());

        await application.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Post_EmptyBody_Returns400()
    {
        ISynapseBus busSubstitute = Substitute.For<ISynapseBus>();

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton(busSubstitute);
        builder.Services.AddRouting();

        await using WebApplication application = builder.Build();
        application.MapSynapsePublish<SampleEvent>("/publish/sample");

        await application.StartAsync(TestContext.Current.CancellationToken);

        HttpClient client = application.GetTestClient();

        StringContent emptyContent = new(string.Empty, System.Text.Encoding.UTF8, "application/json");
        HttpResponseMessage response = await client.PostAsync(
            "/publish/sample",
            emptyContent,
            TestContext.Current.CancellationToken);

        response.StatusCode.ShouldBe(HttpStatusCode.BadRequest);
        await busSubstitute.DidNotReceive().PublishAsync(
            Arg.Any<SampleEvent>(),
            Arg.Any<PublishOptions?>(),
            Arg.Any<CancellationToken>());

        await application.StopAsync(TestContext.Current.CancellationToken);
    }
}
