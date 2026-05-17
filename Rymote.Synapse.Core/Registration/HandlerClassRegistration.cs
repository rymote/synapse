namespace Rymote.Synapse.Registration;

using System.Reflection;
using Microsoft.Extensions.DependencyInjection;

internal static class HandlerClassRegistration
{
    public static void Register(ISynapseBuilder builder, Type handlerType)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(handlerType);

        IEnumerable<Type> payloadTypes = handlerType
            .GetInterfaces()
            .Where(interfaceType => interfaceType.IsGenericType
                && interfaceType.GetGenericTypeDefinition() == typeof(IEventHandler<>))
            .Select(interfaceType => interfaceType.GetGenericArguments()[0]);

        foreach (Type payloadType in payloadTypes)
        {
            MethodInfo subscribeMethod = typeof(HandlerClassRegistration)
                .GetMethod(nameof(SubscribeOne), BindingFlags.Static | BindingFlags.NonPublic)!
                .MakeGenericMethod(payloadType);

            builder.Services.AddSingleton<Subscription>(serviceProvider =>
                (Subscription)subscribeMethod.Invoke(null, [serviceProvider, handlerType])!);
        }
    }

    private static Subscription SubscribeOne<TPayload>(
        IServiceProvider serviceProvider,
        Type handlerType)
    {
        ISynapseBus bus = serviceProvider.GetRequiredService<ISynapseBus>();
        IServiceScopeFactory scopeFactory = serviceProvider.GetRequiredService<IServiceScopeFactory>();

        return bus.Subscribe<TPayload>(async (envelope, context, cancellationToken) =>
        {
            await using AsyncServiceScope scope = scopeFactory.CreateAsyncScope();
            IEventHandler<TPayload> handler =
                (IEventHandler<TPayload>)scope.ServiceProvider.GetRequiredService(handlerType);
            await handler.HandleAsync(envelope, context, cancellationToken);
        });
    }
}
