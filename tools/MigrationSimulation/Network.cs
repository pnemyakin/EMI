using EMI.Replication.Migration;

// One deterministic event queue drives the real async voting code. Requests and replies are
// independent events, so the vote may reach durable storage even if the answer is lost.
sealed class Timeline : TimeProvider
{
    private readonly PriorityQueue<Action, (int Time, int Serial)> _events = new();
    private int _serial;
    public int Now { get; private set; }
    public override long TimestampFrequency => 1000;
    public override long GetTimestamp() => Now;
    public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddMilliseconds(Now);

    public void Schedule(int delay, Action action) =>
        _events.Enqueue(action, (checked(Now + delay), ++_serial));

    public Task Delay(int delay)
    {
        var result = new TaskCompletionSource();
        Schedule(delay, () => result.SetResult());
        return result.Task;
    }

    public void Run(IEnumerable<Task> tasks)
    {
        var pending = tasks.ToList();
        while (_events.TryDequeue(out var action, out var key))
        {
            Now = key.Time;
            action();
        }
        foreach (var task in pending)
        {
            if (!task.IsCompleted) throw new InvalidOperationException("No events for pending work");
            task.GetAwaiter().GetResult();
        }
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new Alarm(this, () => callback(state));
        timer.Change(dueTime, period);
        return timer;
    }

    private sealed class Alarm(Timeline time, Action fire) : ITimer
    {
        private int _version;
        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            if (period != Timeout.InfiniteTimeSpan) throw new NotSupportedException("One-shot timers only");
            int version = ++_version;
            if (dueTime != Timeout.InfiniteTimeSpan)
                time.Schedule(checked((int)dueTime.TotalMilliseconds), () => { if (version == _version) fire(); });
            return true;
        }
        public void Dispose() => ++_version;
        public ValueTask DisposeAsync() { Dispose(); return ValueTask.CompletedTask; }
    }
}

sealed class Route(int from, Scenario scenario, Timeline time, int seed)
{
    internal int Player => from;
    internal bool Healed;
    internal int Losses, Late;
    internal readonly List<string> Trace = [];
    internal bool Visible(int player)
    {
        if (Healed) return player != 1 || !scenario.HostDown || scenario.Return;
        if (scenario.Asymmetric && player == 1 && from == 2) return false;
        return scenario.Groups.Split('|').Any(g => g.Contains((char)('0' + from)) && g.Contains((char)('0' + player)));
    }

    // In a split the independent lobby is reachable from just the successor's side,
    // unless the original host still holds authority. Voter 0 always denotes the lobby.
    internal bool Reachable(int to) => to == 0
        ? !scenario.LobbyDown && (Healed || scenario.Planned || scenario.Retain || !Visible(1))
        : Visible(to);

    private int _sent;
    internal int Latency(int to) => from == to ? 0 : 5 + (from * 7 + to * 11 + seed * 13 + ++_sent * 5) % 25;

    public async ValueTask<T> Send<T>(int voter, bool write, Func<ValueTask<T>> invoke, T lost, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        string prefix = $"{time.Now}/{(write ? 'W' : 'R')}{voter}";
        if (!Reachable(voter))
        {
            Trace.Add(prefix + "/drop");
            ++Losses;
            await time.Delay(80);
            return lost;
        }
        int outward = Latency(voter);
        int back = Latency(voter);
        if (!Healed && scenario.Delayed && write && from == 2 && voter != 2) back += 900;
        await time.Delay(outward);
        var answer = await invoke();
        Trace.Add($"{prefix}/{outward}+{back}");
        await time.Delay(back);
        if (token.IsCancellationRequested)
        {
            ++Late;
            return lost;
        }
        return answer;
    }
}

sealed class Link(int voter, Route route, IMigrationWitness endpoint) : IMigrationWitness
{
    public ValueTask<WorldHead?> ReadAsync(CancellationToken token) =>
        route.Send(voter, false, () => endpoint.ReadAsync(default), null, token);
    public ValueTask<bool> CompareExchangeAsync(WorldHead expected, WorldHead next, CancellationToken token) =>
        route.Send(voter, true, () => endpoint.CompareExchangeAsync(expected, next, default), false, token);
}
