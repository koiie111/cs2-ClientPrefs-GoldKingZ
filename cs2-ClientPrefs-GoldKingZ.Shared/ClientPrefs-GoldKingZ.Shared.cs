using System.Runtime.CompilerServices;
using CounterStrikeSharp.API.Core.Capabilities;

[assembly: InternalsVisibleTo("ClientPrefs-GoldKingZ")]

namespace ClientPrefs_GoldKingZ.Shared;

public static class ClientPrefsApi
{
    public const string CapabilityName = "goldkingz:clientprefs";
    public static readonly PluginCapability<IClientPrefsApi> Capability = new(CapabilityName);
    // CounterStrikeSharp retains the first supplier. Keep it in the shared assembly so
    // consumer reloads resolve the current core without retaining an unloaded plugin.
    private static IClientPrefsApi? _current;
    private static bool _registered;

    internal static void Attach(IClientPrefsApi api)
    {
        if (!_registered)
        {
            Capabilities.RegisterPluginCapability(Capability, static () => _current!);
            _registered = true;
        }
        _current = api;
    }

    internal static void Detach(IClientPrefsApi api)
    {
        if (ReferenceEquals(_current, api)) _current = null;
    }

    public static IClientPrefsApi? Get() => Capability.Get();
}
