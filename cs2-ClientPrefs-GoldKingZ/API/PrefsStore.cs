using System.Globalization;
using System.Reflection;
using ClientPrefs_GoldKingZ.Shared;
using CounterStrikeSharp.API;
using CounterStrikeSharp.API.Core;

namespace ClientPrefs_GoldKingZ;

internal sealed class PrefsStore<T> : IPrefsStore<T>, IStoreLifecycle where T : class, new()
{
    [Flags]
    private enum Backend { None = 0, Cookies = 1, MySql = 2 }

    private sealed class Envelope
    {
        public required PlayerReadiness.Session Session;
        public ulong SteamId => Session.SteamId;
        public required string PlayerName;
        public DateTime Date;
        public T Payload = null!;
        public T CookiesBaseline = null!;
        public T MySqlBaseline = null!;
        public Backend NeedsSave;
        public bool Ready;
        public bool GoneRetryUsed;
        public int Writes;
        public Task<Backend>? CookiesReceipt;
        public Task<Backend>? MySqlReceipt;
    }

    private sealed record PendingDrop(Task<bool> Receipt, List<Action<bool>> Callbacks);

    private readonly PrefsTypeInfo _info = PrefsTypeInfo.Of<T>();
    private readonly ClientPrefsOptions _opts;
    private readonly CookiesBackend<T>? _cookies;
    private readonly bool _hasMySql;
    private MySqlBackend<T>? _mysql;
    private readonly Action<string, bool> _debug;
    private readonly ClientPrefsApiImpl _api;
    private readonly Dictionary<int, Envelope> _bySlot = new();
    private readonly Dictionary<ulong, Envelope> _disconnected = new();
    private readonly Dictionary<ulong, PendingDrop> _drops = new();
    private Task _tail;
    private readonly List<Task> _reads = new();
    private Task<bool>? _cookiesReady;
    private readonly CancellationTokenSource _closing = new();
    private bool _closed;

    public string PluginName { get; }
    public string StoreKey { get; }
    public string TableName { get; }

    public PrefsStore(string pluginName, string storeKey, string tableName,
                      ClientPrefsOptions opts, CookiesBackend<T>? cookies,
                      Action<string, bool> debug, ClientPrefsApiImpl api,
                      Task predecessor)
    {
        PluginName = pluginName;
        StoreKey = storeKey;
        TableName = tableName;
        _opts = opts;
        _cookies = cookies;
        _hasMySql = opts.PrefsAPI_MySqlEnable != PrefsAPI_SaveMode.Disabled;
        _debug = debug;
        _api = api;
        _tail = predecessor;

        _cookiesReady = Queue(async () =>
        {
            var ready = _cookies?.Initialize() ?? true;
            if (_hasMySql)
            {
                _mysql = new MySqlBackend<T>(TableName, _opts, _debug);
                await _mysql.EnsureTableAsync();
            }
            return ready;
        });
    }

    private bool CookiesOn => _opts.PrefsAPI_CookiesEnable != PrefsAPI_SaveMode.Disabled && _cookies != null;
    private bool MySqlOn => _hasMySql && _opts.PrefsAPI_MySqlEnable != PrefsAPI_SaveMode.Disabled;
    private bool DebugEnabled => _opts.PrefsAPI_DebugEnable;
    private Backend Enabled => (CookiesOn ? Backend.Cookies : Backend.None) |
                               (MySqlOn ? Backend.MySql : Backend.None);
    private Backend SaveMode(PrefsAPI_SaveMode mode) =>
        (CookiesOn && _opts.PrefsAPI_CookiesEnable == mode ? Backend.Cookies : Backend.None) |
        (MySqlOn && _opts.PrefsAPI_MySqlEnable == mode ? Backend.MySql : Backend.None);

    // All enqueues happen on the game thread. The queue orders storage effects, including
    // table-wide maintenance and hot replacement. Workers never wait for the queue on that thread.
    private Task<TResult> Queue<TResult>(Func<Task<TResult>> work)
    {
        var previous = _reads.Count == 0 ? _tail : Task.WhenAll([_tail, .. _reads]);
        _reads.Clear();
        var task = Task.Run(async () =>
        {
            try { await previous.ConfigureAwait(false); }
            catch { /* The individual operation reports its failure. */ }
            return await work().ConfigureAwait(false);
        });
        _tail = task;
        return task;
    }

    private Task<TResult> QueueRead<TResult>(Func<Task<TResult>> work)
    {
        var previous = _tail;
        var task = Task.Run(async () =>
        {
            try { await previous.ConfigureAwait(false); }
            catch { /* The individual operation reports its failure. */ }
            return await work().ConfigureAwait(false);
        });
        _reads.RemoveAll(read => read.IsCompleted);
        _reads.Add(task);
        return task;
    }

    private Task<TResult> OnGameThread<TResult>(Func<TResult> action)
    {
        // CounterStrikeSharp's task can run its continuations inline. A storage
        // continuation must return to the worker before it touches a backend.
        var completion = new TaskCompletionSource<TResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        Server.NextWorldUpdate(() =>
        {
            if (_closed) return;
            try { completion.SetResult(action()); }
            catch (Exception ex) { completion.SetException(ex); }
        });
        return completion.Task.WaitAsync(_closing.Token);
    }

    private T Clone(T src) => (T)_info.Clone(src);
    private string DumpValues(T payload) =>
        string.Join(", ", _info.Props.Select(p => $"{p.Name}={p.GetValue(payload)}"));

    private Envelope? FindBySteamId(ulong steamId, out int slot)
    {
        foreach (var kv in _bySlot)
        {
            if (kv.Value.SteamId != steamId) continue;
            slot = kv.Key;
            return kv.Value;
        }
        slot = -1;
        return null;
    }

    private Backend Dirty(Envelope env, Backend targets)
    {
        if (!env.Ready || targets == Backend.None) return Backend.None;
        var dirty = env.NeedsSave & targets;
        if ((targets & Backend.Cookies) != 0 && (dirty & Backend.Cookies) == 0 &&
            _info.DiffersFromBaseline(env.Payload, env.CookiesBaseline)) dirty |= Backend.Cookies;
        if ((targets & Backend.MySql) != 0 && (dirty & Backend.MySql) == 0 &&
            _info.DiffersFromBaseline(env.Payload, env.MySqlBaseline)) dirty |= Backend.MySql;
        return dirty;
    }

    private Dictionary<string, object?> ToDict(T payload)
    {
        var dict = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        foreach (var p in _info.Props)
            dict[p.Name] = p.GetValue(payload);
        return dict;
    }

    private static TResult BuildResult<TResult>(Dictionary<string, object?> values, PropertyInfo[] rProps) where TResult : class, new()
    {
        var data = new TResult();
        foreach (var rp in rProps)
        {
            if (!values.TryGetValue(rp.Name, out var v) || v == null) continue;
            try { rp.SetValue(data, Convert.ChangeType(v, rp.PropertyType, CultureInfo.InvariantCulture)); }
            catch { }
        }
        return data;
    }

    private async Task<(string name, DateTime date, T payload)?> LoadNewestStoredAsync(ulong steamId)
    {
        T? payload = null;
        string name = "";
        DateTime date = DateTime.MinValue;

        if (CookiesOn && CookiesReady)
        {
            var cached = _cookies!.GetCached(steamId);
            if (cached.HasValue)
            {
                payload = Clone(cached.Value.payload);
                name = cached.Value.name;
                date = cached.Value.date;
            }
        }

        if (MySqlOn)
        {
            var row = await _mysql!.LoadAsync(steamId, fast: true);
            if (row.HasValue && row.Value.date >= date)
            {
                payload = Clone(row.Value.payload);
                name = row.Value.name;
                date = row.Value.date;
            }
        }

        return payload == null ? null : (name, date, payload);
    }

    private async Task<bool> DeleteFromBackendsAsync(ulong steamId)
    {
        var cookieOk = !CookiesOn || (CookiesReady && _cookies!.Delete(steamId));
        var mysqlOk = !MySqlOn || (_mysql != null && await _mysql.DeleteAsync(steamId));
        return cookieOk && mysqlOk;
    }

    private void DeliverDone(Action<bool>? done, bool ok)
    {
        if (done == null) return;
        CounterStrikeSharp.API.Server.NextFrame(() =>
        {
            try { done(ok); } catch (Exception ex) { _debug($"done-callback error: {ex.Message}", true); }
        });
    }

    private void RunOnAllStores(Action<IStoreLifecycle, Action<bool>?> op, Action<bool>? done)
    {
        var stores = _api.All;
        if (stores.Length == 0) { DeliverDone(done, false); return; }

        if (done == null)
        {
            foreach (var store in stores)
            {
                try { op(store, null); }
                catch (Exception ex) { _debug($"Operation on {store.TableName} failed: {ex.Message}", true); }
            }
            return;
        }

        int remaining = stores.Length;
        bool allOk = true;

        foreach (var store in stores)
        {
            try
            {
                op(store, ok =>
                {
                    if (!ok) allOk = false;
                    if (Interlocked.Decrement(ref remaining) == 0) DeliverDone(done, allOk);
                });
            }
            catch
            {
                allOk = false;
                if (Interlocked.Decrement(ref remaining) == 0) DeliverDone(done, allOk);
            }
        }
    }

    public bool IsPlayerReady(int slot, ulong steamId) =>
        _bySlot.TryGetValue(slot, out var env) && env.SteamId == steamId && env.Ready;

    public void OnPlayerLoaded(CCSPlayerController player, Action<CCSPlayerController, T> callback, bool All_Plugins = false)
    {
        if (_closed || player is not { IsValid: true, IsBot: false, IsHLTV: false }) return;
        var session = _api.Readiness.Get(player.Slot, player.SteamID);
        _api.Readiness.Add(session, this, All_Plugins, live =>
        {
            if (!_bySlot.TryGetValue(session.Slot, out var env) || !env.Ready || env.SteamId != session.SteamId)
                return;
            try { callback(live, env.Payload); }
            catch (Exception ex) { _debug($"OnPlayerLoaded callback error: {ex.Message}", true); }
        });
    }

    public void LoadPlayer(int slot, ulong steamId, string name) =>
        LoadPlayer(slot, steamId, name, reload: _opts.PrefsAPI_ReloadOnReconnect);

    private void LoadPlayer(int slot, ulong steamId, string name, bool reload)
    {
        if (_closed) return;
        var session = _api.Readiness.Get(slot, steamId);
        if (_bySlot.TryGetValue(slot, out var current) && ReferenceEquals(current.Session, session)) return;

        if (current != null) OnPlayerDisconnect(slot, null);
        var moved = FindBySteamId(steamId, out var oldSlot);
        if (moved != null && oldSlot != slot) OnPlayerDisconnect(oldSlot, null);
        _disconnected.TryGetValue(steamId, out var previous);
        if (previous is { Ready: true } && !reload)
        {
            RestoreDisconnected(previous, session, name);
            return;
        }

        var env = new Envelope { Session = session, PlayerName = name, Date = DateTime.Now };
        _bySlot[slot] = env;
        if (previous == null && !MySqlOn && (!CookiesOn || (_tail.IsCompletedSuccessfully && CookiesReady)))
        {
            FinishLoad(env, CookiesOn ? _cookies!.GetCached(steamId) : null, null);
            return;
        }

        _api.Readiness.Started(session, this);
        _ = QueueRead(async () =>
        {
            (string name, DateTime date, T payload)? cookie = null;
            (string name, DateTime date, T payload)? mysql = null;
            if (_closing.IsCancellationRequested) return false;
            var readable = !CookiesOn || CookiesReady;
            try
            {
                if (CookiesOn && readable) cookie = _cookies!.GetCached(steamId);
                if (MySqlOn) mysql = await _mysql!.LoadAsync(steamId, visitingPlayer: name);
            }
            catch (Exception ex)
            {
                readable = false;
                _debug($"Load {steamId} failed: {ex.Message}", true);
            }
            Server.NextWorldUpdate(() =>
            {
                if (!_api.Readiness.IsCurrent(session) || !_bySlot.TryGetValue(slot, out var active)
                    || !ReferenceEquals(active, env)) return;

                if (_disconnected.TryGetValue(steamId, out var unsaved) && Dirty(unsaved, Enabled) != Backend.None)
                {
                    RestoreDisconnected(unsaved, session, name);
                    return;
                }
                if (!readable)
                {
                    _api.Readiness.Failed(session, this);
                    return;
                }
                try { FinishLoad(env, cookie, mysql); }
                catch (Exception ex)
                {
                    _api.Readiness.Failed(session, this);
                    _debug($"Applying preferences for {steamId} failed: {ex.Message}", true);
                }
            });
            return true;
        });
    }

    private void RestoreDisconnected(Envelope env, PlayerReadiness.Session session, string name)
    {
        _disconnected.Remove(session.SteamId);
        env.Session = session;
        env.PlayerName = name;
        env.GoneRetryUsed = false;
        _bySlot[session.Slot] = env;
        _api.Readiness.Finished(session, this);
    }

    private bool CookiesReady => _cookiesReady is { IsCompletedSuccessfully: true, Result: true };

    private void FinishLoad(Envelope env, (string name, DateTime date, T payload)? cookie,
                            (string name, DateTime date, T payload)? mysql)
    {
        var payload = new T();
        T? stored = cookie?.payload;
        var date = cookie?.date ?? env.Date;
        if (mysql is { } row && (cookie == null || row.date >= date))
        {
            stored = row.payload;
            date = row.date;
        }
        if (stored != null)
        {
            foreach (var property in _info.Props)
                if (property.GetValue(stored) is { } value) property.SetValue(payload, value);
            if (cookie.HasValue)
            {
                var name = env.PlayerName;
                var steamId = env.SteamId;
                var seen = DateTime.Now;
                _ = Queue(() =>
                {
                    _cookies!.RecordVisit(steamId, name, seen);
                    return Task.FromResult(true);
                });
            }
        }
        env.Date = date;
        env.Payload = payload;
        env.CookiesBaseline = env.MySqlBaseline = Clone(payload);
        env.Ready = true;
        if (DebugEnabled) _debug($"Player {env.PlayerName} ready in {TableName}: [{DumpValues(payload)}]", false);
        _api.Readiness.Finished(env.Session, this);
    }

    private bool TryGetReadyEnvelope(int slot, out Envelope env)
    {
        if (_bySlot.TryGetValue(slot, out env!))
        {
            if (env.Ready) return true;
            _api.Readiness.ShowWait(env.Session);
        }
        env = null!;
        return false;
    }

    public bool TryGetValue(CCSPlayerController player, out T data)
    {
        if (player is { IsValid: true, IsBot: false, IsHLTV: false } &&
            _bySlot.TryGetValue(player.Slot, out var env) && env.SteamId == player.SteamID)
        {
            if (env.Ready) { data = env.Payload; return true; }
            _api.Readiness.ShowWait(env.Session, player);
        }
        data = null!;
        return false;
    }

    public bool TryGetValue(int slot, out T data)
    {
        if (TryGetReadyEnvelope(slot, out var e)) { data = e.Payload; return true; }
        data = null!;
        return false;
    }

    public bool TryGetValue(CCSPlayerController player, Action<T> action)
    {
        if (!TryGetValue(player, out var data)) return false;
        action(data);
        return true;
    }

    public bool TryGetValue(int slot, Action<T> action)
    {
        if (!TryGetReadyEnvelope(slot, out var e)) return false;
        action(e.Payload);
        return true;
    }

    public bool TryGetValue(ulong steamId, out T data)
    {
        var env = FindBySteamId(steamId, out _);
        if (env is { Ready: true }) { data = env.Payload; return true; }
        if (env != null) _api.Readiness.ShowWait(env.Session);
        data = null!;
        return false;
    }

    public bool TryGetValue(ulong steamId, Action<T> action)
    {
        if (!TryGetValue(steamId, out var data)) return false;
        action(data);
        return true;
    }

    public void FetchPlayer(ulong steamId, Action<T?> callback)
    {
        void Deliver(T? result) => CounterStrikeSharp.API.Server.NextFrame(() =>
        {
            try { callback(result); } catch (Exception ex) { _debug($"FetchPlayer callback error: {ex.Message}", true); }
        });

        var env = FindBySteamId(steamId, out var slot);
        if (env is { Ready: true })
        {
            Server.NextFrame(() =>
            {
                if (_bySlot.TryGetValue(slot, out var active) && ReferenceEquals(active, env))
                {
                    try { callback(env.Payload); }
                    catch (Exception ex) { _debug($"FetchPlayer callback error: {ex.Message}", true); }
                }
                else FetchPlayer(steamId, callback);
            });
            return;
        }
        if (_disconnected.TryGetValue(steamId, out var detached))
        {
            Deliver(Clone(detached.Payload));
            return;
        }
        if (_closed || Enabled == Backend.None) { Deliver(null); return; }

        _ = QueueRead(async () =>
        {
            T? result = null;
            try
            {
                var row = await LoadNewestStoredAsync(steamId);
                if (row != null)
                {
                    result = row.Value.payload;
                    if (DebugEnabled) _debug($"FetchPlayer: row for {steamId} (date {row.Value.date:yyyy-MM-dd HH:mm:ss})", false);
                }
                else if (DebugEnabled) _debug($"FetchPlayer: no stored data for {steamId}", false);
            }
            catch (Exception ex) { _debug($"FetchPlayer error: {ex.Message}", true); }
            Deliver(result);
            return true;
        });
    }

    public void FetchPlayer<TResult>(ulong steamId, Action<List<PrefsSearchResult<TResult>>> callback, bool All_Plugins = false) where TResult : class, new()
    {
        var targets = All_Plugins ? _api.All : new IStoreLifecycle[] { this };
        var rProps = typeof(TResult).GetProperties(BindingFlags.Public | BindingFlags.Instance);

        var queries = targets.Select(store => (store, result: store.GetRawAsync(steamId))).ToArray();
        _ = Task.Run(async () =>
        {
            var list = new List<PrefsSearchResult<TResult>>();
            foreach (var (store, result) in queries)
            {
                try
                {
                    var row = await result;
                    if (row == null) continue;

                    list.Add(new PrefsSearchResult<TResult>
                    {
                        PlayerSteamID = steamId,
                        PlayerName    = row.Value.name,
                        DateAndTime   = row.Value.date,
                        Plugin        = store.PluginName,
                        Table         = store.TableName,
                        Data          = BuildResult<TResult>(row.Value.values, rProps),
                    });
                }
                catch (Exception ex) { _debug($"FetchPlayer<TResult> store '{store.PluginName}' error: {ex.Message}", true); }
            }

            if (DebugEnabled) _debug($"FetchPlayer<TResult> {steamId} (All_Plugins={All_Plugins}) -> {list.Count} plugin row(s)", false);
            CounterStrikeSharp.API.Server.NextFrame(() =>
            {
                try { callback(list); } catch (Exception ex) { _debug($"FetchPlayer<TResult> callback error: {ex.Message}", true); }
            });
        });
    }

    public async Task<(string name, DateTime date, Dictionary<string, object?> values)?> GetRawAsync(ulong steamId)
    {
        var env = FindBySteamId(steamId, out _);
        if (env is { Ready: true } || _disconnected.TryGetValue(steamId, out env))
            return (env.PlayerName, env.Date, ToDict(env.Payload));

        if (_closed) return null;
        try
        {
            var row = await QueueRead(() => LoadNewestStoredAsync(steamId));
            if (row == null) return null;
            return (row.Value.name, row.Value.date, ToDict(row.Value.payload));
        }
        catch (Exception ex) { _debug($"GetRawAsync error: {ex.Message}", true); return null; }
    }
    private async Task<List<(ulong steamId, string name, DateTime date, T payload)>> SearchCoreAsync(string fieldName, object value)
    {
        var empty = new List<(ulong, string, DateTime, T)>();

        bool byName = fieldName.Equals(PrefsTypeInfo.NameColumn, StringComparison.OrdinalIgnoreCase);
        var prop = byName ? null : _info.Props.FirstOrDefault(p => p.Name.Equals(fieldName, StringComparison.OrdinalIgnoreCase));

        if (!byName && prop == null)
        {
            if (DebugEnabled) _debug($"SearchByField: unknown field '{fieldName}' (valid: {PrefsTypeInfo.NameColumn}, {string.Join(", ", _info.Props.Select(p => p.Name))})", false);
            return empty;
        }

        object converted;
        try
        {
            converted = byName ? value?.ToString() ?? ""
                               : Convert.ChangeType(value, prop!.PropertyType, CultureInfo.InvariantCulture);
        }
        catch
        {
            if (DebugEnabled) _debug($"SearchByField: value '{value}' cannot convert to {(byName ? "string" : prop!.PropertyType.Name)}", false);
            return empty;
        }

        var merged = new Dictionary<ulong, (string name, DateTime date, T payload)>();

        bool Matches(T payload, string name)
        {
            if (byName) return string.Equals(name, (string)converted, StringComparison.OrdinalIgnoreCase);
            var v = prop!.GetValue(payload);
            return v != null && v.Equals(converted);
        }

        try
        {
            if (CookiesOn && CookiesReady)
            {
                foreach (var (steamId, name, date, payload) in _cookies!.SearchCached(Matches))
                    if (!merged.TryGetValue(steamId, out var ex) || date > ex.date)
                        merged[steamId] = (name, date, Clone(payload));
            }

            if (MySqlOn)
            {
                object sqlValue = converted;
                if (!byName && prop!.PropertyType == typeof(float))
                    sqlValue = CookiesBackend<T>.FloatToStorage((float)converted);

                string column = byName ? PrefsTypeInfo.NameColumn : prop!.Name;
                foreach (var (steamId, name, date, payload, matches) in await _mysql!.SearchAsync(column, sqlValue, merged.Keys))
                {
                    var cookie = CookiesOn && CookiesReady ? _cookies!.GetCached(steamId) : null;
                    if (cookie.HasValue && cookie.Value.date > date) continue;
                    if (matches) merged[steamId] = (name, date, payload);
                    else merged.Remove(steamId);
                }
            }

            await OnGameThread(() =>
            {
                foreach (var env in _disconnected.Values.Concat(_bySlot.Values))
                {
                    if (!env.Ready) continue;
                    if (Matches(env.Payload, env.PlayerName))
                        merged[env.SteamId] = (env.PlayerName, env.Date, Clone(env.Payload));
                    else
                        merged.Remove(env.SteamId);
                }
                return true;
            });
        }
        catch (Exception ex) { _debug($"SearchByField error: {ex.Message}", true); }

        return merged.Select(kv => (kv.Key, kv.Value.name, kv.Value.date, kv.Value.payload)).ToList();
    }

    public void SearchByField(string fieldName, object value, Action<List<PrefsSearchResult<T>>> callback)
    {
        var query = SearchRows(fieldName, value);
        _ = Task.Run(async () =>
        {
            var rows = await query;
            var list = rows.Select(r => new PrefsSearchResult<T>
            {
                PlayerSteamID = r.steamId,
                PlayerName    = r.name,
                DateAndTime   = r.date,
                Plugin        = PluginName,
                Data          = r.payload,
            }).ToList();

            if (DebugEnabled) _debug($"SearchByField '{fieldName}' = '{value}' -> {list.Count} match(es)", false);
            CounterStrikeSharp.API.Server.NextFrame(() =>
            {
                try { callback(list); } catch (Exception ex) { _debug($"SearchByField callback error: {ex.Message}", true); }
            });
        });
    }

    public void SearchByField<TResult>(string fieldName, object value, Action<List<PrefsSearchResult<TResult>>> callback, bool All_Plugins = false) where TResult : class, new()
    {
        var targets = All_Plugins ? _api.All : new IStoreLifecycle[] { this };
        var rProps = typeof(TResult).GetProperties(BindingFlags.Public | BindingFlags.Instance);

        var queries = targets.Select(store => (store, result: store.SearchRawAsync(fieldName, value))).ToArray();
        _ = Task.Run(async () =>
        {
            var list = new List<PrefsSearchResult<TResult>>();
            foreach (var (store, result) in queries)
            {
                try
                {
                    var rows = await result;
                    foreach (var (steamId, name, date, values) in rows)
                        list.Add(new PrefsSearchResult<TResult>
                        {
                            PlayerSteamID = steamId,
                            PlayerName    = name,
                            DateAndTime   = date,
                            Plugin        = store.PluginName,
                            Table         = store.TableName,
                            Data          = BuildResult<TResult>(values, rProps),
                        });
                }
                catch (Exception ex) { _debug($"SearchByField<TResult> store '{store.PluginName}' error: {ex.Message}", true); }
            }

            if (DebugEnabled) _debug($"SearchByField<TResult> '{fieldName}' = '{value}' (All_Plugins={All_Plugins}) -> {list.Count} match(es)", false);
            CounterStrikeSharp.API.Server.NextFrame(() =>
            {
                try { callback(list); } catch (Exception ex) { _debug($"SearchByField<TResult> callback error: {ex.Message}", true); }
            });
        });
    }

    public async Task<List<(ulong steamId, string name, DateTime date, Dictionary<string, object?> values)>> SearchRawAsync(string column, object value)
    {
        var rows = await SearchRows(column, value);
        return rows.Select(r => (r.steamId, r.name, r.date, ToDict(r.payload))).ToList();
    }

    private Task<List<(ulong steamId, string name, DateTime date, T payload)>> SearchRows(string field, object value) =>
        _closed ? Task.FromResult(new List<(ulong, string, DateTime, T)>())
                : QueueRead(() => SearchCoreAsync(field, value));

    public void ModifyAndSave(ulong steamId, Action<T> modify, Action<bool>? done = null)
    {
        if (_closed || _drops.ContainsKey(steamId)) { DeliverDone(done, false); return; }
        var online = FindBySteamId(steamId, out var slot);
        if (online != null)
        {
            Server.NextFrame(() =>
            {
                if (_closed || !_bySlot.TryGetValue(slot, out var active) ||
                    !ReferenceEquals(active, online) || !active.Ready || _drops.ContainsKey(steamId))
                {
                    DeliverDone(done, false);
                    return;
                }
                try
                {
                    modify(active.Payload);
                    ForceSaveSlot(slot, done);
                }
                catch (Exception ex)
                {
                    _debug($"ModifyAndSave online error: {ex.Message}", true);
                    DeliverDone(done, false);
                }
            });
            return;
        }

        var targets = Enabled;
        if (targets == Backend.None) { DeliverDone(done, false); return; }

        if (_disconnected.TryGetValue(steamId, out var detached))
        {
            try
            {
                var payload = Clone(detached.Payload);
                modify(payload);
                detached.Payload = payload;
                Save([Capture(detached, targets)]);
                _ = ConfirmSave(detached, done);
            }
            catch (Exception ex)
            {
                _debug($"ModifyAndSave offline error: {ex.Message}", true);
                DeliverDone(done, false);
            }
            return;
        }

        _ = Queue(async () =>
        {
            var ok = false;
            try
            {
                if (CookiesOn && !CookiesReady) return false;
                var row = await LoadNewestStoredAsync(steamId);
                var payload = row?.payload ?? new T();
                var write = await OnGameThread(() =>
                {
                    if (_closed || FindBySteamId(steamId, out _) != null) return null;
                    modify(payload);
                    return new Write(steamId, row?.name ?? "", DateTime.Now, Clone(payload), targets, null);
                });
                if (write != null) ok = await WriteRows([write]) == targets;
            }
            catch (Exception ex) { _debug($"ModifyAndSave offline error: {ex.Message}", true); }
            finally { DeliverDone(done, ok); }
            return ok;
        });
    }

    public void ForceSave(CCSPlayerController player, Action<bool>? done = null, bool All_Plugins = false)
    {
        if (player == null || !player.IsValid || player.IsBot || player.IsHLTV) { DeliverDone(done, false); return; }
        ForceSave(player.Slot, done, All_Plugins);
    }

    public void ForceSave(int slot, Action<bool>? done = null, bool All_Plugins = false)
    {
        if (All_Plugins)
        {
            if (DebugEnabled) _debug($"ForceSave slot {slot} (All_Plugins = true)", false);
            RunOnAllStores((store, cb) => store.ForceSaveSlot(slot, cb), done);
        }
        else ForceSaveSlot(slot, done);
    }

    public void ForceSave(ulong steamId, Action<bool>? done = null, bool All_Plugins = false)
    {
        var env = FindBySteamId(steamId, out var slot);
        if (env == null)
        {
            if (DebugEnabled) _debug($"ForceSave steamId {steamId} — not in memory, nothing to save", false);
            DeliverDone(done, false);
            return;
        }
        ForceSave(slot, done, All_Plugins);
    }

    public void ForceSaveSlot(int slot, Action<bool>? done = null)
    {
        if (!_bySlot.TryGetValue(slot, out var env) || !env.Ready || _drops.ContainsKey(env.SteamId))
        {
            DeliverDone(done, false);
            return;
        }
        var targets = Dirty(env, Enabled);
        if (targets == Backend.None)
        {
            _ = ConfirmSave(env, done);
            return;
        }
        try
        {
            var player = Utilities.GetPlayerFromSlot(slot);
            if (player is { IsValid: true } && player.SteamID == env.SteamId)
                env.PlayerName = player.PlayerName ?? env.PlayerName;
        }
        catch (Exception ex)
        {
            if (DebugEnabled) _debug($"Could not refresh name for slot {slot}: {ex.Message}", false);
        }
        Save([Capture(env, targets)]);
        _ = ConfirmSave(env, done);
    }

    private async Task ConfirmSave(Envelope env, Action<bool>? done)
    {
        if (done == null) return;
        var cookies = env.CookiesReceipt;
        var mysql = env.MySqlReceipt;
        try
        {
            var cookieOk = cookies == null || ((await cookies.ConfigureAwait(false)) & Backend.Cookies) != 0;
            var mysqlOk = mysql == null || ((await mysql.ConfigureAwait(false)) & Backend.MySql) != 0;
            DeliverDone(done, cookieOk && mysqlOk);
        }
        catch (Exception ex)
        {
            _debug($"ForceSave failed: {ex.Message}", true);
            DeliverDone(done, false);
        }
    }

    public void DropPlayer(CCSPlayerController player, Action<bool>? done = null, bool All_Plugins = false)
    {
        if (player == null || !player.IsValid || player.IsBot || player.IsHLTV) { DeliverDone(done, false); return; }
        DropPlayer(player.Slot, done, All_Plugins);
    }

    public void DropPlayer(int slot, Action<bool>? done = null, bool All_Plugins = false)
    {
        if (All_Plugins)
        {
            if (DebugEnabled) _debug($"DropPlayer slot {slot} (All_Plugins = true)", false);
            RunOnAllStores((store, cb) => store.DropSlot(slot, cb), done);
        }
        else DropSlot(slot, done);
    }

    public void DropPlayer(ulong steamId, Action<bool>? done = null, bool All_Plugins = false)
    {
        if (All_Plugins)
        {
            if (DebugEnabled) _debug($"DropPlayer steamId {steamId} (All_Plugins = true)", false);
            RunOnAllStores((store, cb) => store.DropSteam(steamId, cb), done);
        }
        else DropSteam(steamId, done);
    }

    public void DropSteam(ulong steamId, Action<bool>? done = null)
    {
        if (_closed) { DeliverDone(done, false); return; }
        if (_drops.TryGetValue(steamId, out var pending))
        {
            if (done != null) pending.Callbacks.Add(done);
            return;
        }

        var online = FindBySteamId(steamId, out _);
        var originalSession = online?.Session;
        _disconnected.TryGetValue(steamId, out var detached);

        void Apply()
        {
            if (_disconnected.TryGetValue(steamId, out var saved) &&
                (ReferenceEquals(saved, online) || ReferenceEquals(saved, detached)))
                _disconnected.Remove(steamId);
            var active = FindBySteamId(steamId, out var slot);
            if (active == null || (!ReferenceEquals(active, online) && !ReferenceEquals(active, detached))) return;
            _bySlot.Remove(slot);
            if (!_opts.PrefsAPI_LoadDefaultAfterDrop && ReferenceEquals(active.Session, originalSession))
            {
                _api.Readiness.Failed(active.Session, this);
                return;
            }
            var fresh = new Envelope { Session = active.Session, PlayerName = active.PlayerName, Date = DateTime.Now };
            _bySlot.Add(slot, fresh);
            FinishLoad(fresh, null, null);
        }

        if (Enabled == Backend.None)
        {
            Apply();
            DeliverDone(done, online != null || detached != null);
            return;
        }

        var callbacks = new List<Action<bool>>();
        if (done != null) callbacks.Add(done);
        var receipt = Queue(async () =>
        {
            bool ok = false;
            try { ok = await DeleteFromBackendsAsync(steamId); }
            catch (Exception ex) { _debug($"DropPlayer error: {ex.Message}", true); }
            Server.NextWorldUpdate(() =>
            {
                _drops.Remove(steamId);
                if (ok && !_closed) Apply();
                foreach (var callback in callbacks) DeliverDone(callback, ok);
            });
            return ok;
        });
        _drops.Add(steamId, new PendingDrop(receipt, callbacks));
    }

    public void DropSlot(int slot, Action<bool>? done = null)
    {
        if (_bySlot.TryGetValue(slot, out var env)) DropSteam(env.SteamId, done);
        else DeliverDone(done, false);
    }

    private sealed record Write(ulong SteamId, string Name, DateTime Date, T Payload,
                                Backend Targets, Envelope? Owner, Task<bool>? PriorDrop = null);

    private Write Capture(Envelope env, Backend targets)
    {
        env.Date = DateTime.Now;
        return new Write(env.SteamId, env.PlayerName, env.Date, Clone(env.Payload), targets, env,
            _drops.GetValueOrDefault(env.SteamId)?.Receipt);
    }

    private async Task<Backend> WriteRows(IReadOnlyList<Write> writes)
    {
        var committed = Backend.None;
        foreach (var backend in new[] { Backend.Cookies, Backend.MySql })
        {
            // Disconnect, map end or unload can capture the old envelope before the
            // game thread sees the delete receipt. Its queued write may only run if deletion failed.
            var rows = writes.Where(row => (row.Targets & backend) != 0 &&
                                           row.PriorDrop is not { IsCompletedSuccessfully: true, Result: true })
                .Select(row =>
                {
                    var copy = Clone(row.Payload);
                    _info.FillNullStrings(copy);
                    return (row.SteamId, row.Name, row.Date, copy);
                }).ToList();
            if (rows.Count == 0)
            {
                if (writes.Any(row => (row.Targets & backend) != 0)) committed |= backend;
                continue;
            }
            try
            {
                bool ok = backend == Backend.Cookies
                    ? CookiesReady && _cookies!.SaveMany(rows)
                    : _mysql != null && await _mysql.SaveManyAsync(rows);
                if (ok) committed |= backend;
            }
            catch (Exception ex) { _debug($"{backend} save failed: {ex.Message}", true); }
        }
        return committed;
    }

    private void Save(List<Write> writes, bool cleanup = false)
    {
        foreach (var row in writes)
        {
            var env = row.Owner!;
            env.Writes++;
            // Until receipt, treat this snapshot as the latest queued value. A newer
            // mutation back to an older value must still enqueue a corrective write.
            if ((row.Targets & Backend.Cookies) != 0) env.CookiesBaseline = row.Payload;
            if ((row.Targets & Backend.MySql) != 0) env.MySqlBaseline = row.Payload;
            env.NeedsSave &= ~row.Targets;
        }
        var receipt = Queue(async () =>
        {
            var committed = await WriteRows(writes);
            if (writes.Count != 0)
                Server.NextWorldUpdate(() =>
                {
                    if (_closed) return;
                    foreach (var row in writes)
                    {
                        var env = row.Owner!;
                        env.Writes--;
                        var failed = row.Targets & ~committed;
                        if ((row.Targets & Backend.Cookies) != 0 && ReferenceEquals(env.CookiesBaseline, row.Payload))
                        {
                            env.CookiesReceipt = null;
                            env.NeedsSave |= failed & Backend.Cookies;
                        }
                        if ((row.Targets & Backend.MySql) != 0 && ReferenceEquals(env.MySqlBaseline, row.Payload))
                        {
                            env.MySqlReceipt = null;
                            env.NeedsSave |= failed & Backend.MySql;
                        }
                        ForgetCleanDisconnected(env);
                    }
                });

            if (cleanup)
            {
                if (CookiesOn && CookiesReady)
                    _cookies!.RemoveOld(_opts.PrefsAPI_CookiesAutoRemoveInactivePlayersOlderThanDays);
                if (MySqlOn && _mysql != null)
                    await _mysql.DeleteOldAsync(_opts.PrefsAPI_MySqlAutoRemoveInactivePlayersOlderThanDays);
            }
            return committed;
        });
        foreach (var row in writes)
        {
            if ((row.Targets & Backend.Cookies) != 0) row.Owner!.CookiesReceipt = receipt;
            if ((row.Targets & Backend.MySql) != 0) row.Owner!.MySqlReceipt = receipt;
        }
    }

    private void ForgetCleanDisconnected(Envelope env)
    {
        if (env.Writes != 0 || !_disconnected.TryGetValue(env.SteamId, out var current) ||
            !ReferenceEquals(current, env) || Dirty(env, Enabled) != Backend.None) return;
        _disconnected.Remove(env.SteamId);
    }

    public void OnPlayerDisconnect(int slot, string? name)
    {
        if (!_bySlot.Remove(slot, out var env) || !env.Ready) return;
        if (!string.IsNullOrEmpty(name)) env.PlayerName = name;
        _disconnected[env.SteamId] = env;
        var targets = Dirty(env, SaveMode(PrefsAPI_SaveMode.OnPlayerDisconnect));
        if (targets != Backend.None) Save([Capture(env, targets)]);
        ForgetCleanDisconnected(env);
    }

    public void OnMapEnd(Func<int, ulong, bool> isConnected)
    {
        var mode = SaveMode(PrefsAPI_SaveMode.OnMapEnd);
        var writes = new List<Write>();
        foreach (var (slot, env) in _bySlot.ToArray())
        {
            var dirty = Dirty(env, Enabled);
            if (dirty == Backend.None && env.Writes == 0)
            {
                _bySlot.Remove(slot);
                continue;
            }
            if (!isConnected(slot, env.SteamId))
            {
                _bySlot.Remove(slot);
                _disconnected[env.SteamId] = env;
                continue;
            }

            var targets = dirty & mode;
            if (targets != Backend.None) writes.Add(Capture(env, targets));
        }

        foreach (var (steamId, env) in _disconnected.ToArray())
        {
            var targets = Dirty(env, Enabled);
            if (targets == Backend.None) continue;
            if (env.GoneRetryUsed)
            {
                _disconnected.Remove(steamId);
                _debug($"Map end: unsaved preferences for {steamId} exhausted retry", true);
                continue;
            }
            env.GoneRetryUsed = true;
            writes.Add(Capture(env, targets));
        }
        if (Enabled != Backend.None) Save(writes, cleanup: true);
    }

    private List<Write> CollectAndClear()
    {
        var writes = new List<Write>();
        // A reconnect may still have a loading envelope in the slot while its
        // previous connection owns unsaved data.
        var active = _bySlot.Values.Where(env => env.Ready);
        foreach (var env in active.Concat(_disconnected.Values).DistinctBy(env => env.SteamId))
        {
            var targets = Dirty(env, Enabled);
            if (env.Writes != 0) targets |= Enabled;
            if (targets != Backend.None) writes.Add(Capture(env, targets));
        }
        _disconnected.Clear();
        _bySlot.Clear();
        return writes;
    }

    public void Refresh()
    {
        if (_closed) return;
        var writes = CollectAndClear();
        foreach (var row in writes) _disconnected[row.SteamId] = row.Owner!;
        if (CookiesOn && _cookiesReady is { IsCompleted: true } && !CookiesReady)
            _cookiesReady = Queue(() => Task.FromResult(_cookies!.Initialize()));
        if (writes.Count != 0) Save(writes);
        foreach (var player in Utilities.GetPlayers())
            if (player is { IsValid: true, IsBot: false, IsHLTV: false })
                LoadPlayer(player.Slot, player.SteamID, player.PlayerName ?? "", reload: true);
    }

    public void Unload() => _api.Remove(this);

    public Task Close()
    {
        if (_closed) return _tail;
        _closed = true;
        _closing.Cancel();
        var writes = CollectAndClear();
        return Queue(async () =>
        {
            try
            {
                var committed = await WriteRows(writes);
                if (writes.Any(row => (row.Targets & ~committed) != 0))
                    _debug($"Unload '{TableName}': some preferences could not be saved", true);
            }
            finally
            {
                try { _cookies?.Dispose(); }
                finally { _mysql?.Dispose(); }
            }
            return true;
        });
    }
}
