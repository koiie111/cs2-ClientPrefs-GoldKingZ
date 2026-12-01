using CounterStrikeSharp.API.Core;

namespace ClientPrefs_GoldKingZ;

internal interface IStoreLifecycle
{
    string PluginName { get; }
    string StoreKey   { get; }
    string TableName  { get; }

    void LoadPlayer(int slot, ulong steamId, string name);
    void OnPlayerDisconnect(int slot, string? name);
    void OnMapEnd(Func<int, ulong, bool> isConnected);

    void Refresh();
    void ForceSaveSlot(int slot, Action<bool>? done = null);
    void DropSlot(int slot, Action<bool>? done = null);
    void DropSteam(ulong steamId, Action<bool>? done = null);
    Task Close();

    bool IsPlayerReady(int slot, ulong steamId);

    Task<(string name, DateTime date, Dictionary<string, object?> values)?> GetRawAsync(ulong steamId);
    Task<List<(ulong steamId, string name, DateTime date, Dictionary<string, object?> values)>> SearchRawAsync(string column, object value);
}