using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using ClientPrefs_GoldKingZ;
using ClientPrefs_GoldKingZ.Shared;
using CounterStrikeSharp.API;
using CounterStrikeSharp.API.Core;
using Microsoft.Data.Sqlite;

// Drive the same world-update and next-frame queues that CounterStrikeSharp pumps in CS2.
var queues = new[] { "_onWorldUpdateTaskQueue", "_onTickTaskQueue" }.Select(name =>
    (ConcurrentQueue<Action>)typeof(Server).GetField(name, BindingFlags.NonPublic | BindingFlags.Static)!
        .GetValue(null)!).ToArray();
var root = Directory.CreateTempSubdirectory("clientprefs-regression-");
var core = Plugin("Core");
var consumer = Plugin("Consumer");
var apiType = typeof(MainPlugin).Assembly.GetType("ClientPrefs_GoldKingZ.ClientPrefsApiImpl", true)!;
var api = (IClientPrefsApi)Activator.CreateInstance(apiType, core)!;
var file = Path.Combine(core.ModuleDirectory, "Consumer", "cookies.db");
const ulong steam = 222;
const int slot = 2;

try
{
    var store = Create("offline", PrefsAPI_SaveMode.OnMapEnd);
    Connect(store);
    store.TryGetValue(slot, p => p.Score = 11);
    Disconnect(store);
    bool? saved = null;
    store.ModifyAndSave(steam, p => p.Score++, ok => saved = ok);
    Until(() => saved.HasValue);
    MapEnd(store);
    DrainCore();
    Check(saved == true && Scalar("SELECT Score FROM offline") == 12, "offline edit survives map end");

    store = Create("receipt", PrefsAPI_SaveMode.OnPlayerDisconnect);
    Connect(store);
    Scalar("CREATE TRIGGER reject_write BEFORE INSERT ON receipt BEGIN SELECT RAISE(FAIL,'test failure'); END");
    store.TryGetValue(slot, p => p.Score = 8);
    bool? first = null, second = null;
    store.ForceSave(slot, ok => first = ok);
    store.ForceSave(slot, ok => second = ok);
    Until(() => first.HasValue && second.HasValue);
    Check(first == false && second == false, "both callers see the failed commit");
    Disconnect(store);
    WaitForWrites(store);
    Scalar("DROP TRIGGER reject_write");
    MapEnd(store);
    WaitForWrites(store);
    Check(Scalar("SELECT Score FROM receipt") == 8, "map end retries a failed disconnect save");

    // A queued search is waiting for a world update. Core unload must still finish its final save.
    Connect(store);
    store.TryGetValue(slot, p => p.Score = 19);
    store.SearchByField("Score", 19, _ => { });
    DrainCore();
    Check(Scalar("SELECT Score FROM receipt") == 19, "shutdown drains storage without another frame");

    Scalar("CREATE TABLE legacy (PlayerSteamID INTEGER PRIMARY KEY, Score TEXT)");
    Scalar("INSERT INTO legacy VALUES (222, '73')");
    store = Create("legacy", PrefsAPI_SaveMode.OnMapEnd);
    Connect(store);
    Check(store.TryGetValue(slot, out var migrated) && migrated.Score == 73,
        "type migration preserves rows missing legacy metadata columns");
    DrainCore();

    // No configured endpoint can answer. A valid empty result would allow defaults, a failed read must not.
    store = api.CreatePrefs<Prefs>(consumer, new() { PrefsAPI_MySqlEnable = PrefsAPI_SaveMode.OnMapEnd });
    Invoke(store, "LoadPlayer", slot, steam, "Player");
    Until(() => ((List<Task>)Field(store, "_reads")).All(t => t.IsCompleted));
    Check(!(bool)Invoke(store, "IsPlayerReady", slot, steam)!, "MySQL failure keeps live data unavailable");
    var modified = false;
    bool? result = null;
    store.ModifyAndSave(steam + 1, _ => modified = true, ok => result = ok);
    Until(() => result.HasValue);
    Check(!modified && result == false, "offline mutation requires a successful read");
    result = null;
    store.DropPlayer(slot, ok => result = ok);
    Until(() => result.HasValue);
    Check(result == false && !(bool)Invoke(store, "IsPlayerReady", slot, steam)!,
        "failed delete cannot publish defaults for an unread player");
}
finally
{
    DrainCore();
    SqliteConnection.ClearAllPools();
    root.Delete(true);
}

TestPlugin Plugin(string directory)
{
    var plugin = (TestPlugin)RuntimeHelpers.GetUninitializedObject(typeof(TestPlugin));
    plugin.ModulePath = Path.Combine(root.FullName, directory, "Plugin.dll");
    return plugin;
}

IPrefsStore<Prefs> Create(string table, PrefsAPI_SaveMode mode) =>
    api.CreatePrefs<Prefs>(consumer, new() { PrefsAPI_TableName = table, PrefsAPI_CookiesEnable = mode });

void Connect(IPrefsStore<Prefs> store)
{
    Invoke(store, "LoadPlayer", slot, steam, "Player");
    Until(() => (bool)Invoke(store, "IsPlayerReady", slot, steam)!);
}

void Disconnect(IPrefsStore<Prefs> store) => Invoke(store, "OnPlayerDisconnect", slot, "Player");

void MapEnd(IPrefsStore<Prefs> store) =>
    Invoke(store, "OnMapEnd", (Func<int, ulong, bool>)((_, _) => false));

void WaitForWrites(IPrefsStore<Prefs> store) => Until(() => ((Task)Field(store, "_tail")).IsCompleted);
void DrainCore() => Invoke(api, "UnloadAllStores");

int Scalar(string sql)
{
    using var db = new SqliteConnection($"Data Source={file};Pooling=False");
    db.Open();
    using var cmd = db.CreateCommand();
    cmd.CommandText = sql;
    return Convert.ToInt32(cmd.ExecuteScalar());
}

void Until(Func<bool> done)
{
    var timer = Stopwatch.StartNew();
    while (!done())
    {
        Pump();
        if (timer.Elapsed > TimeSpan.FromSeconds(10)) throw new TimeoutException("Timed out waiting for fixture");
        Thread.Sleep(1);
    }
    Pump();

    void Pump()
    {
        foreach (var queue in queues)
            while (queue.TryDequeue(out var action)) action();
    }
}

static void Check(bool success, string label)
{
    if (!success) throw new InvalidOperationException(label);
    Console.WriteLine($"PASS {label}");
}

static object Field(object obj, string name) =>
    obj.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(obj)!;

static object? Invoke(object obj, string name, params object?[] args) =>
    obj.GetType().GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance)
        .Single(m => m.Name == name && m.GetParameters().Length == args.Length).Invoke(obj, args);

public sealed class Prefs { public int Score { get; set; } }
internal sealed class TestPlugin : BasePlugin
{
    public override string ModuleName => "Storage fixture";
    public override string ModuleVersion => "1";
}
