using ClientPrefs_GoldKingZ.Shared;
using CounterStrikeSharp.API;
using CounterStrikeSharp.API.Core;
using CounterStrikeSharp.API.Core.Capabilities;

namespace ClientPrefs_GoldKingZ;

public sealed class MainPlugin : BasePlugin
{
    public override string ModuleName => "Shared player Preferences API Per-Plugin Isolation With [Cookies(SQLite) + MySQL]";
    public override string ModuleVersion => "1.0.4";
    public override string ModuleAuthor => "Gold KingZ";
    public override string ModuleDescription => "https://github.com/oqyh";
	public static MainPlugin Instance { get; set; } = null!;

    private readonly ClientPrefsApiImpl _api;
    private bool _mapEndHandled;

    public MainPlugin()
    {
        _api = new ClientPrefsApiImpl(this);
    }

    public override void Load(bool hotReload)
    {
        Instance = this;
        Capabilities.RegisterPluginCapability(ClientPrefsApi.Capability, () => _api);

        RegisterEventHandler<EventPlayerConnectFull>(OnPlayerConnectFull);
        RegisterListener<Listeners.OnClientDisconnect>(OnPlayerDisconnect);
        RegisterListener<Listeners.OnMapStart>(OnMapStart);
        RegisterListener<Listeners.OnMapEnd>(OnMapEnd);
    }

    public override void Unload(bool hotReload)
    {
        _api.UnloadAllStores();
    }

    private HookResult OnPlayerConnectFull(EventPlayerConnectFull @event, GameEventInfo info)
    {
        if (@event == null) return HookResult.Continue;

        var player = @event.Userid;
        if (player == null || !player.IsValid || player.IsBot || player.IsHLTV) return HookResult.Continue;

        var slot = player.Slot;
        var steamId = player.SteamID;
        var name = player.PlayerName ?? "";
        foreach (var store in _api.All)
            store.LoadPlayer(slot, steamId, name);

        return HookResult.Continue;
    }

    private void OnPlayerDisconnect(int slot)
    {
        var player = Utilities.GetPlayerFromSlot(slot);
        string? name = player is { IsValid: true, IsBot: false, IsHLTV: false } ? player.PlayerName : null;
        _api.Readiness.Clear(slot);
        foreach (var store in _api.All)
            store.OnPlayerDisconnect(slot, name);
    }

    private void OnMapStart(string mapName)
    {
        _mapEndHandled = false;
    }

    private void OnMapEnd()
    {
        if (_mapEndHandled)
        {
            DebugCore("OnMapEnd fired again — already handled, skipping duplicate");
            return;
        }
        _mapEndHandled = true;
        _api.Readiness.ClearAll();
        var players = new Dictionary<int, ulong>();
        bool IsConnected(int slot, ulong steamId)
        {
            if (!players.TryGetValue(slot, out var current))
            {
                var player = Utilities.GetPlayerFromSlot(slot);
                current = player is { IsValid: true, IsBot: false, IsHLTV: false } ? player.SteamID : 0;
                players.Add(slot, current);
            }
            return current != 0 && current == steamId;
        }

        foreach (var store in _api.All)
            store.OnMapEnd(IsConnected);
    }

    internal static void DebugCore(string message)
    {
        const string prefix = "[ClientPrefs]";
        Con.WriteLine($"{Con.Inverse}{Con.DeepPink}{prefix}{Con.Reset} {Con.DeepPink}{message}");
    }
}