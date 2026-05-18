using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Rymote.Synapse.AspNetCore;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.AspNetCore;

public class SynapseHealthEndpointIntegrationTests
{
    [Fact]
    public async Task Get_NoClusterManager_Returns200WithHealthyStatus()
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddRouting();

        await using WebApplication application = builder.Build();
        application.MapSynapseHealth();

        await application.StartAsync(TestContext.Current.CancellationToken);

        HttpClient client = application.GetTestClient();
        HttpResponseMessage response = await client.GetAsync(
            "/synapse/health",
            TestContext.Current.CancellationToken);

        response.StatusCode.ShouldBe(HttpStatusCode.OK);

        string body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        using JsonDocument document = JsonDocument.Parse(body);
        JsonElement root = document.RootElement;

        root.GetProperty("status").GetString().ShouldBe("healthy");
        root.GetProperty("peer_count").GetInt32().ShouldBe(0);
        root.GetProperty("peers").GetArrayLength().ShouldBe(0);

        await application.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Get_CustomPath_HealthEndpointResponds()
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddRouting();

        await using WebApplication application = builder.Build();
        application.MapSynapseHealth("/health/cluster");

        await application.StartAsync(TestContext.Current.CancellationToken);

        HttpClient client = application.GetTestClient();
        HttpResponseMessage response = await client.GetAsync(
            "/health/cluster",
            TestContext.Current.CancellationToken);

        response.StatusCode.ShouldBe(HttpStatusCode.OK);

        await application.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Get_ResponseBody_ContainsRequiredJsonProperties()
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddRouting();

        await using WebApplication application = builder.Build();
        application.MapSynapseHealth();

        await application.StartAsync(TestContext.Current.CancellationToken);

        HttpClient client = application.GetTestClient();
        HttpResponseMessage response = await client.GetAsync(
            "/synapse/health",
            TestContext.Current.CancellationToken);

        string body = await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken);
        using JsonDocument document = JsonDocument.Parse(body);
        JsonElement root = document.RootElement;

        root.TryGetProperty("self_identity", out _).ShouldBeTrue("self_identity property must exist");
        root.TryGetProperty("peer_count", out _).ShouldBeTrue("peer_count property must exist");
        root.TryGetProperty("peers", out _).ShouldBeTrue("peers property must exist");
        root.TryGetProperty("status", out _).ShouldBeTrue("status property must exist");

        await application.StopAsync(TestContext.Current.CancellationToken);
    }
}
