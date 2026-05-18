using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Rymote.Synapse.AspNetCore.Internal;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.AspNetCore;

public static class SynapseHealthEndpointExtensions
{
    public static IEndpointConventionBuilder MapSynapseHealth(
        this IEndpointRouteBuilder endpoints,
        string pattern = "/synapse/health")
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        return endpoints.MapGet(pattern, async (HttpContext context) =>
        {
            ClusterManager? manager = context.RequestServices.GetService<ClusterManager>();
            SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(manager);
            context.Response.StatusCode = document.Status == "unhealthy" ? StatusCodes.Status503ServiceUnavailable : StatusCodes.Status200OK;
            await context.Response.WriteAsJsonAsync(document, context.RequestAborted);
        });
    }
}
