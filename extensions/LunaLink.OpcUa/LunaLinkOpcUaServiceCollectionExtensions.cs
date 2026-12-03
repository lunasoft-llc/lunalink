using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace LunaLink.OpcUa;

public static class LunaLinkOpcUaServiceCollectionExtensions
{
    /// <summary>
    /// Adds the OPC UA server facade. Call it after the application's <see cref="ILunaLinkServerCallback"/> and the
    /// <see cref="LunaLinkNodeTracker"/> are registered: the callback registration is wrapped (decorated) so that every
    /// value and node event also updates the OPC UA address space, and a hosted service starts the OPC UA server.
    /// </summary>
    public static IServiceCollection AddLunaLinkOpcUa(this IServiceCollection services, Action<LunaLinkOpcUaOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var options = services.AddOptions<LunaLinkOpcUaOptions>();
        if (configure != null) options.Configure(configure);

        var original = services.LastOrDefault(d => d.ServiceType == typeof(ILunaLinkServerCallback) && d.ServiceKey == null)
            ?? throw new InvalidOperationException(
                "AddLunaLinkOpcUa must be called after the ILunaLinkServerCallback of the application is registered.");
        services.Remove(original);

        // Register the application callback under its own descriptor type so it is created exactly as before.
        services.Add(ServiceDescriptor.Describe(typeof(UndecoratedCallback), sp => new UndecoratedCallback(CreateOriginal(sp, original)), original.Lifetime));
        services.Add(ServiceDescriptor.Describe(typeof(ILunaLinkServerCallback),
            sp => sp.GetRequiredService<LunaLinkOpcUaServer>().Decorate(sp.GetRequiredService<UndecoratedCallback>().Inner),
            original.Lifetime));

        services.AddSingleton<LunaLinkOpcUaServer>();
        services.AddHostedService<LunaLinkOpcUaHostedService>();
        return services;
    }

    private sealed class UndecoratedCallback(ILunaLinkServerCallback inner)
    {
        public ILunaLinkServerCallback Inner { get; } = inner;
    }

    private static ILunaLinkServerCallback CreateOriginal(IServiceProvider sp, ServiceDescriptor d)
    {
        if (d.ImplementationInstance is ILunaLinkServerCallback instance) return instance;
        if (d.ImplementationFactory != null) return (ILunaLinkServerCallback)d.ImplementationFactory(sp);
        return (ILunaLinkServerCallback)ActivatorUtilities.CreateInstance(sp, d.ImplementationType!);
    }
}

/// <summary>Starts the OPC UA server with the host and stops it on shutdown.</summary>
internal sealed class LunaLinkOpcUaHostedService : IHostedService
{
    private readonly LunaLinkOpcUaServer _server;
    private readonly ILogger<LunaLinkOpcUaHostedService> _logger;

    public LunaLinkOpcUaHostedService(LunaLinkOpcUaServer server, ILogger<LunaLinkOpcUaHostedService> logger)
    {
        _server = server;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await _server.StartAsync(cancellationToken);
        _logger.LogInformation("LunaLink OPC UA server started at {Endpoint}.", _server.EndpointUrl);
    }

    public Task StopAsync(CancellationToken cancellationToken) => _server.StopAsync(cancellationToken);
}
