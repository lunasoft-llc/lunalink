using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace LunaLink.Bridge.Mqtt;

public static class LunaLinkMqttBridgeServiceCollectionExtensions
{
    /// <summary>
    /// Puts the MQTT bridge in front of the registered <see cref="ILunaLinkServerCallback"/>. Call it after you
    /// registered your callback and after <c>LunaLinkNodeTracker</c> is registered (as a singleton).
    /// </summary>
    public static IServiceCollection AddLunaLinkMqttBridge(this IServiceCollection services, Action<LunaLinkMqttBridgeOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var original = services.LastOrDefault(d => d.ServiceType == typeof(ILunaLinkServerCallback))
            ?? throw new InvalidOperationException(
                "No ILunaLinkServerCallback is registered. Register your callback before calling AddLunaLinkMqttBridge.");
        services.Remove(original);

        // The application's callback stays registered under its own key, so the bridge can wrap it.
        var innerKey = new object();
        if (original.IsKeyedService)
            throw new InvalidOperationException("A keyed ILunaLinkServerCallback registration is not supported.");
        services.Add(CloneAsKeyed(original, innerKey));

        services.Configure(configure);
        services.AddSingleton(sp => new LunaLinkMqttBridge(
            sp.GetRequiredKeyedService<ILunaLinkServerCallback>(innerKey),
            sp.GetRequiredService<LunaLinkNodeTracker>(),
            sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<LunaLinkMqttBridgeOptions>>(),
            sp.GetService<Microsoft.Extensions.Logging.ILoggerFactory>()));
        services.AddSingleton<ILunaLinkServerCallback>(sp => sp.GetRequiredService<LunaLinkMqttBridge>());
        services.AddSingleton<IHostedService, LunaLinkMqttBridgeHostedService>();
        return services;
    }

    private static ServiceDescriptor CloneAsKeyed(ServiceDescriptor d, object key)
    {
        // The wrapped callback is always a singleton: the master holds one callback for its whole life.
        if (d.ImplementationInstance != null)
            return ServiceDescriptor.KeyedSingleton(typeof(ILunaLinkServerCallback), key, d.ImplementationInstance);
        if (d.ImplementationFactory != null)
        {
            var factory = d.ImplementationFactory;
            return ServiceDescriptor.KeyedSingleton(typeof(ILunaLinkServerCallback), key, (sp, _) => factory(sp));
        }
        return ServiceDescriptor.KeyedSingleton(typeof(ILunaLinkServerCallback), key, d.ImplementationType!);
    }
}
