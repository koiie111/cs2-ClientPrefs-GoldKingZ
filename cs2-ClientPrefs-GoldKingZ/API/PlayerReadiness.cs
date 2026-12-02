using CounterStrikeSharp.API;
using CounterStrikeSharp.API.Core;

namespace ClientPrefs_GoldKingZ;

// All session and callback state belongs to the game thread.
internal sealed class PlayerReadiness(Func<IStoreLifecycle[]> stores)
{
    internal sealed class Session
    {
        public required int Slot;
        public required ulong SteamId;
        public bool WaitShown;
        public long LastWait;
        internal readonly HashSet<IStoreLifecycle> Pending = new();
        internal readonly Dictionary<long, Waiter> Waiters = new();
    }

    internal sealed record Waiter(IStoreLifecycle Store, bool All, Action<CCSPlayerController> Callback)
    {
        internal bool Scheduled;
    }

    private readonly Dictionary<int, Session> _sessions = new();
    private long _nextWaiter;

    public Session Get(int slot, ulong steamId)
    {
        if (_sessions.TryGetValue(slot, out var current) && current.SteamId == steamId)
            return current;

        Clear(slot);
        var session = new Session { Slot = slot, SteamId = steamId };
        _sessions.Add(slot, session);
        return session;
    }

    public bool IsCurrent(Session session) =>
        _sessions.TryGetValue(session.Slot, out var current) && ReferenceEquals(current, session);

    public void Add(Session session, IStoreLifecycle store, bool all, Action<CCSPlayerController> callback)
    {
        var id = ++_nextWaiter;
        session.Waiters.Add(id, new Waiter(store, all, callback));
        Changed(session);
        var slot = session.Slot;
        // The timer captures only IDs, so invalidating a session releases the callback immediately.
        Server.RunOnTick(Server.TickCount + 3001, () =>
        {
            if (_sessions.TryGetValue(slot, out var current))
                current.Waiters.Remove(id);
        });
    }

    private bool Ready(Session session, Waiter waiter)
    {
        if (!waiter.Store.IsPlayerReady(session.Slot, session.SteamId)) return false;
        if (waiter.All)
            foreach (var store in stores())
                if (!store.IsPlayerReady(session.Slot, session.SteamId)) return false;
        return true;
    }

    public void Changed(Session session)
    {
        if (!IsCurrent(session)) return;
        foreach (var (id, waiter) in session.Waiters)
        {
            if (waiter.Scheduled || !Ready(session, waiter)) continue;
            waiter.Scheduled = true;
            Server.NextFrame(() => Deliver(session, id));
        }

        if (session.WaitShown && session.Pending.Count == 0)
        {
            session.WaitShown = false;
            Server.NextFrame(() =>
            {
                if (IsCurrent(session) && session.Pending.Count == 0 && FindLive(session) is { } player)
                    Print(player, "PrintToChatToPlayer.ClientPrefs.Loaded");
            });
        }
    }

    private void Deliver(Session session, long id)
    {
        if (!IsCurrent(session) || !session.Waiters.TryGetValue(id, out var waiter)) return;
        waiter.Scheduled = false;
        if (!Ready(session, waiter)) return;
        session.Waiters.Remove(id);
        if (FindLive(session) is { } player) waiter.Callback(player);
    }

    private static CCSPlayerController? FindLive(Session session)
    {
        try
        {
            var player = Utilities.GetPlayerFromSlot(session.Slot);
            return player is { IsValid: true, IsBot: false, IsHLTV: false }
                && player.SteamID == session.SteamId ? player : null;
        }
        catch (InvalidOperationException) { return null; }
    }

    public void ShowWait(Session session, CCSPlayerController? player = null)
    {
        if (!IsCurrent(session) || session.Pending.Count == 0) return;
        var now = Environment.TickCount64;
        if (session.WaitShown && now - session.LastWait < 3000) return;
        player ??= FindLive(session);
        if (player == null) return;
        if (!Print(player, "PrintToChatToPlayer.ClientPrefs.Loading")) return;
        session.WaitShown = true;
        session.LastWait = now;
    }

    private static bool Print(CCSPlayerController player, string key)
    {
        try
        {
            LoadNotifier.AdvancedPlayerPrintToChat(player, null!, MainPlugin.Instance.Localizer[key]);
            return true;
        }
        catch { return false; }
    }

    public void Started(Session session, IStoreLifecycle store) => session.Pending.Add(store);

    public void Finished(Session session, IStoreLifecycle store)
    {
        session.Pending.Remove(store);
        Changed(session);
    }

    public void Failed(Session session, IStoreLifecycle store)
    {
        session.Pending.Remove(store);
        session.WaitShown = false;
    }

    public void StoresChanged(IStoreLifecycle? removed = null)
    {
        foreach (var session in _sessions.Values)
        {
            if (removed != null)
            {
                session.Pending.Remove(removed);
                foreach (var (id, waiter) in session.Waiters)
                    if (ReferenceEquals(waiter.Store, removed)) session.Waiters.Remove(id);
            }
            Changed(session);
        }
    }

    public void Clear(int slot)
    {
        if (_sessions.Remove(slot, out var previous)) previous.Waiters.Clear();
    }

    public void ClearAll()
    {
        foreach (var session in _sessions.Values) session.Waiters.Clear();
        _sessions.Clear();
    }
}
