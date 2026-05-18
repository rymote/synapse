using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace Rymote.Synapse.AspNetCore;

public static class SynapsePublishEndpointExtensions
{
    public static IEndpointConventionBuilder MapSynapsePublish<TPayload>(
        this IEndpointRouteBuilder endpoints,
        string pattern)
        where TPayload : notnull
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrEmpty(pattern);

        return endpoints.MapPost(pattern, async (HttpContext context, ISynapseBus bus) =>
        {
            TPayload? payload;
            try
            {
                payload = await context.Request.ReadFromJsonAsync<TPayload>(context.RequestAborted);
            }
#pragma warning disable CA1031
            catch (Exception deserializationException) when (deserializationException is not OperationCanceledException)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
#pragma warning restore CA1031

            if (payload is null)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            await bus.PublishAsync(payload, cancellationToken: context.RequestAborted);
            context.Response.StatusCode = StatusCodes.Status202Accepted;
        });
    }
}
