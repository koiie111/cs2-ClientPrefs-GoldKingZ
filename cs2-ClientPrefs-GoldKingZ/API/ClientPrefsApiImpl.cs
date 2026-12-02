using System.Text.RegularExpressions;
using ClientPrefs_GoldKingZ.Shared;
using CounterStrikeSharp.API.Core;

namespace ClientPrefs_GoldKingZ;

internal sealed class ClientPrefsApiImpl : IClientPrefsApi
{
    private readonly BasePlugin _core;
    private IStoreLifecycle[] _stores = [];
    private readonly Dictionary<string, Task> _closing = new(StringComparer.Ordinal);

    internal IStoreLifecycle[] All => Volatile.Read(ref _stores);
    internal PlayerReadiness Readiness { get; }

    public ClientPrefsApiImpl(BasePlugin core)
    {
        _core = core;
        Readiness = new PlayerReadiness(() => All);
    }

    public IPrefsStore<T> CreatePrefs<T>(BasePlugin plugin, ClientPrefsOptions options)
        where T : class, new()
    {
        if (plugin == null)  throw new ArgumentNullException(nameof(plugin));
        if (options == null) throw new ArgumentNullException(nameof(options));

        string pluginName = Path.GetFileName(plugin.ModuleDirectory);
        string typeName   = typeof(T).Name;

        string rawName = string.IsNullOrWhiteSpace(options.PrefsAPI_TableName)
            ? $"{pluginName}_{typeName}"
            : options.PrefsAPI_TableName!;
        string tableName = SanitizeTableName(rawName);

        string storeKey = $"{pluginName}::{tableName}";

        Action<string, bool> debug = (msg, important) =>
        {
            if (!important && !options.PrefsAPI_DebugEnable) return;
            string prefix = $"[ClientPrefs]->[{pluginName}]";
            Con.WriteLine($"{Con.Bold}{Con.HotPink}{prefix}{Con.Reset} {Con.HotPink}{msg}");
        };

        _ = PrefsTypeInfo.Of<T>();
        var dbPath = Path.Combine(_core.ModuleDirectory, pluginName, "cookies.db");
        var cookies = options.PrefsAPI_CookiesEnable == PrefsAPI_SaveMode.Disabled
            ? null : new CookiesBackend<T>(dbPath, tableName, debug);

        var old = Array.Find(All, s => s.StoreKey == storeKey);
        if (old != null) Remove(old);
        _closing.TryGetValue(storeKey, out var predecessor);
        var store = new PrefsStore<T>(
            pluginName, storeKey, tableName, options, cookies, debug, this,
            predecessor ?? Task.CompletedTask);
        Volatile.Write(ref _stores, [.. All, store]);
        Readiness.StoresChanged();
        return store;
    }

    internal void Remove(IStoreLifecycle store)
    {
        if (!Array.Exists(All, s => ReferenceEquals(s, store))) return;
        Volatile.Write(ref _stores, Array.FindAll(All, s => !ReferenceEquals(s, store)));
        foreach (var (key, closing) in _closing.ToArray())
            if (closing.IsCompletedSuccessfully) _closing.Remove(key);
        _closing[store.StoreKey] = store.Close();
        Readiness.StoresChanged(store);
    }

    internal void UnloadAllStores()
    {
        Readiness.ClearAll();
        foreach (var store in All) Remove(store);
        // The host can terminate or load a new core as soon as Unload returns.
        // Consumers still close asynchronously during their ordinary hot reload.
        var drain = Task.WhenAll(_closing.Values);
        try
        {
            if (!drain.Wait(TimeSpan.FromSeconds(10)))
                MainPlugin.DebugCore("Core unload timed out after 10s; pending storage writes are unconfirmed.");
        }
        catch (AggregateException ex) { MainPlugin.DebugCore($"Core unload failed: {ex.GetBaseException().Message}"); }
    }

    private static readonly Regex _sanitizer = new(@"[^A-Za-z0-9_]", RegexOptions.Compiled);
    private static string SanitizeTableName(string raw)
    {
        var clean = _sanitizer.Replace(raw, "_");
        if (clean.Length == 0 || char.IsDigit(clean[0])) clean = "ClientPrefs_" + clean;
        return clean.Length > 64 ? clean.Substring(0, 64) : clean;
    }
}