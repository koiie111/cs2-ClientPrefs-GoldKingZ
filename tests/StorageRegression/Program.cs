using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using ClientPrefs_GoldKingZ;
using ClientPrefs_GoldKingZ.Shared;
using CounterStrikeSharp.API;
using CounterStrikeSharp.API.Core;
using Microsoft.Data.Sqlite;
using MySqlConnector;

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
    Disconnect(store);
    MapEnd(store);
    WaitForWrites(store);
    Check(Scalar("SELECT Score FROM legacy WHERE DateAndTime='' AND [ClientPrefs$LastSeen] IS NOT NULL") == 73,
        "SQLite cleanup preserves an unchanged returning player's legacy row");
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
    DrainCore();
    TestOnlineDrop(true);
    TestOnlineDrop(false);
    if (args is ["--mysql-port", var port]) TestSharedMySql(int.Parse(port));
}
finally
{
    DrainCore();
    SqliteConnection.ClearAllPools();
    root.Delete(true);
}

void TestOnlineDrop(bool defaults)
{
    var table = defaults ? "drop_defaults" : "drop_empty";
    var store = api.CreatePrefs<Prefs>(consumer, new()
    {
        PrefsAPI_TableName = table, PrefsAPI_CookiesEnable = PrefsAPI_SaveMode.OnPlayerDisconnect,
        PrefsAPI_LoadDefaultAfterDrop = defaults
    });
    Connect(store);
    store.TryGetValue(slot, out var live);
    live.Score = 73;
    Check(Receipt(cb => store.ForceSave(slot, cb)), "seeded SQLite");
    Scalar($"CREATE TRIGGER reject_drop BEFORE DELETE ON {table} BEGIN SELECT RAISE(FAIL,'test failure'); END");
    Check(!Receipt(cb => store.DropPlayer(slot, cb)) && store.TryGetValue(slot, out var retained) &&
          ReferenceEquals(live, retained) && retained.Score == 73 && Scalar($"SELECT Score FROM {table}") == 73,
          $"failed online drop preserves live reference and disk row (defaults={defaults})");
    Scalar("DROP TRIGGER reject_drop");
    Check(Receipt(cb => store.DropPlayer(slot, cb)) && Scalar($"SELECT COUNT(*) FROM {table}") == 0 &&
          store.TryGetValue(slot, out var fresh) == defaults && (!defaults || fresh.Score == 0),
          $"successful retry applies configured reset (defaults={defaults})");
    Disconnect(store);
    Connect(store);
    store.TryGetValue(slot, p => p.Score = 42);
    bool? dropped = null;
    store.DropPlayer(slot, ok => dropped = ok);
    Disconnect(store);
    WaitForWrites(store);
    Until(() => dropped.HasValue);
    Check(dropped == true && Scalar($"SELECT COUNT(*) FROM {table}") == 0,
          "disconnect during delete cannot recreate the row");
    DrainCore();
}

bool Receipt(Action<Action<bool>> operation)
{
    bool? result = null;
    operation(ok => result = ok);
    Until(() => result.HasValue);
    return result == true;
}

// Optional fixture: two disposable schemas prefs1 and prefs2 on a loopback MySQL.
void TestSharedMySql(int port)
{
    var table = "prefs_test_" + Guid.NewGuid().ToString("N");
    MySqlServer Endpoint(string schema) => new()
    {
        Server = "127.0.0.1", Port = port, Database = schema, Username = "root", Password = ""
    };
    var single = new ClientPrefsOptions
    {
        PrefsAPI_TableName = table, PrefsAPI_MySqlEnable = PrefsAPI_SaveMode.OnMapEnd,
        PrefsAPI_MySqlConfig = new() { MySql_Servers = [Endpoint("prefs1")] }
    };
    int Sql(string schema, string query)
    {
        using var conn = new MySqlConnection($"Server=127.0.0.1;Port={port};Database={schema};User ID=root");
        conn.Open();
        using var cmd = new MySqlCommand(query, conn);
        return Convert.ToInt32(cmd.ExecuteScalar());
    }
    int Matches(IPrefsStore<Prefs> s, int score)
    {
        int? count = null;
        s.SearchByField("Score", score, rows => count = rows.Count(row => row.PlayerSteamID == steam));
        Until(() => count.HasValue);
        return count!.Value;
    }
    try
    {
        Sql("prefs1", $"CREATE TABLE {table} (PlayerSteamID BIGINT UNSIGNED PRIMARY KEY, PlayerName VARCHAR(255) NOT NULL, DateAndTime DATETIME NOT NULL, Score INT NOT NULL)");
        var a = api.CreatePrefs<Prefs>(Plugin("A"), single);
        var b = api.CreatePrefs<Prefs>(Plugin("B"), single);
        Check(Receipt(cb => a.ModifyAndSave(steam, p => p.Score = 10, cb)), "seeded shared row");
        Sql("prefs1", $"UPDATE {table} SET DateAndTime=NOW()-INTERVAL 30 DAY");
        Connect(a);
        Disconnect(a);
        MapEnd(a);
        WaitForWrites(a);
        Check(Sql("prefs1", $"SELECT COUNT(*) FROM {table} WHERE DateAndTime < NOW()-INTERVAL 7 DAY") == 1,
              "unchanged visit protects an active player from cleanup without advancing the preference version");
        Connect(a);
        Disconnect(a);
        Check(Receipt(cb => b.ModifyAndSave(steam, p => p.Score = 20, cb)), "second store saved 20");
        MapEnd(a);
        WaitForWrites(a);
        Check(Sql("prefs1", $"SELECT Score FROM {table}") == 20, "old server's map end preserves newer shared preferences");
        DrainCore();

        single.PrefsAPI_MySqlConfig.MySql_Servers!.Add(Endpoint("prefs2"));
        single.PrefsAPI_CookiesEnable = PrefsAPI_SaveMode.OnPlayerDisconnect;
        var multi = api.CreatePrefs<Prefs>(consumer, single);
        Check(Receipt(cb => multi.ModifyAndSave(steam, p => p.Score = 36, cb)), "seeded all three copies");
        Sql("prefs2", $"UPDATE {table} SET Score=50, DateAndTime=DATE_ADD(DateAndTime, INTERVAL 1 DAY)");
        Check(Matches(multi, 36) == 0 && Matches(multi, 50) == 1, "search resolves newer nonmatching and matching MySQL rows");
        Sql("prefs2", $"UPDATE {table} SET DateAndTime=NOW()-INTERVAL 1 DAY");
        Check(Matches(multi, 50) == 0, "search checks SQLite and other MySQL rows for MySQL-only candidates");
        foreach (var schema in new[] { "prefs1", "prefs2" })
            Sql(schema, $"UPDATE {table} SET Score=17, DateAndTime=NOW()-INTERVAL 2 DAY");
        Check(Matches(multi, 17) == 0 && Matches(multi, 36) == 1, "newer SQLite row wins over matching MySQL copies");
        var trigger = table + "_reject";
        Sql("prefs2", $"CREATE TRIGGER {trigger} BEFORE DELETE ON {table} FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture'");
        Check(!Receipt(cb => multi.DropPlayer(steam, cb)) && Sql("prefs1", $"SELECT COUNT(*) FROM {table}") == 0 &&
              Sql("prefs2", $"SELECT COUNT(*) FROM {table}") == 1, "one rejected endpoint makes the drop fail");
        Sql("prefs2", $"DROP TRIGGER {trigger}");
        Check(Receipt(cb => multi.DropPlayer(steam, cb)) && Sql("prefs2", $"SELECT COUNT(*) FROM {table}") == 0,
              "retry removes remaining copy after partial delete");
        DrainCore();

        single.PrefsAPI_MySqlConfig.MySql_Servers!.Add(Endpoint(table + "_absent"));
        single.PrefsAPI_MySqlRetryAttempts = 1;
        var partial = api.CreatePrefs<Prefs>(consumer, single);
        Check(!Receipt(cb => partial.ModifyAndSave(steam, p => p.Score = 8, cb)) &&
              !Receipt(cb => partial.DropPlayer(steam, cb)), "missing configured endpoint prevents success receipts");
    }
    finally
    {
        DrainCore();
        foreach (var schema in new[] { "prefs1", "prefs2" }) Sql(schema, $"DROP TABLE IF EXISTS {table}");
    }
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
