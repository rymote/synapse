namespace Rymote.Synapse.Registration;

using System.Linq.Expressions;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Rymote.Synapse.Attributes;

internal static class AttributeHandlerScanner
{
    public static void RegisterFromAssembly(ISynapseBuilder builder, Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(assembly);

        foreach (Type type in assembly.GetExportedTypes())
        {
            foreach (MethodInfo method in type.GetMethods(BindingFlags.Instance | BindingFlags.Public))
            {
                if (method.GetCustomAttribute<SynapseHandlerAttribute>(inherit: false) is null)
                {
                    continue;
                }

                ParameterInfo[] parameters = method.GetParameters();
                if (!IsHandlerSignature(parameters, out Type? payloadType))
                {
                    throw new InvalidOperationException(
                        $"Method {type.FullName}.{method.Name} is decorated with [SynapseHandler] but does not match the required signature " +
                        $"`Task M(Envelope<TPayload>, IEventContext, CancellationToken)`.");
                }

                builder.Services.AddScoped(type);
                RegisterMethod(builder, type, method, payloadType!);
            }
        }
    }

    private static bool IsHandlerSignature(ParameterInfo[] parameters, out Type? payloadType)
    {
        payloadType = null;
        if (parameters.Length != 3) return false;
        if (!parameters[0].ParameterType.IsGenericType
            || parameters[0].ParameterType.GetGenericTypeDefinition() != typeof(Envelope<>)) return false;
        if (parameters[1].ParameterType != typeof(IEventContext)) return false;
        if (parameters[2].ParameterType != typeof(CancellationToken)) return false;
        payloadType = parameters[0].ParameterType.GetGenericArguments()[0];
        return true;
    }

    private static void RegisterMethod(
        ISynapseBuilder builder,
        Type declaringType,
        MethodInfo method,
        Type payloadType)
    {
        MethodInfo subscribeMethod = typeof(AttributeHandlerScanner)
            .GetMethod(nameof(SubscribeOne), BindingFlags.Static | BindingFlags.NonPublic)!
            .MakeGenericMethod(payloadType);

        Delegate compiledInvoker = BuildHandlerDelegate(method, payloadType, declaringType);

        builder.Services.AddSingleton<Subscription>(serviceProvider =>
            (Subscription)subscribeMethod.Invoke(
                null,
                [serviceProvider, declaringType, compiledInvoker])!);
    }

    private static Subscription SubscribeOne<TPayload>(
        IServiceProvider serviceProvider,
        Type declaringType,
        Delegate compiledInvoker)
    {
        ISynapseBus bus = serviceProvider.GetRequiredService<ISynapseBus>();
        IServiceScopeFactory scopeFactory = serviceProvider.GetRequiredService<IServiceScopeFactory>();

        var typedInvoker = (Func<object, Envelope<TPayload>, IEventContext, CancellationToken, Task>)compiledInvoker;

        return bus.Subscribe<TPayload>(async (envelope, context, cancellationToken) =>
        {
            await using AsyncServiceScope scope = scopeFactory.CreateAsyncScope();
            object instance = scope.ServiceProvider.GetRequiredService(declaringType);
            await typedInvoker(instance, envelope, context, cancellationToken);
        });
    }

    private static Delegate BuildHandlerDelegate(MethodInfo method, Type payloadType, Type declaringType)
    {
        Type envelopeType = typeof(Envelope<>).MakeGenericType(payloadType);
        ParameterExpression instance = Expression.Parameter(typeof(object), "instance");
        ParameterExpression envelope = Expression.Parameter(envelopeType, "envelope");
        ParameterExpression context = Expression.Parameter(typeof(IEventContext), "context");
        ParameterExpression cancellationToken = Expression.Parameter(typeof(CancellationToken), "ct");

        MethodCallExpression call = Expression.Call(
            Expression.Convert(instance, declaringType),
            method,
            envelope, context, cancellationToken);

        Type delegateType = typeof(Func<,,,,>)
            .MakeGenericType(typeof(object), envelopeType, typeof(IEventContext), typeof(CancellationToken), typeof(Task));

        return Expression.Lambda(delegateType, call, instance, envelope, context, cancellationToken).Compile();
    }
}
