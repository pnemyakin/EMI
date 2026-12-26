namespace EMI.Replication.Migration;

public enum RecoveryCause { Planned, HostLost }
public enum RecoveryFailure { NoQuorum, NoCandidate, DifferentWorld, WrongSession, Timeout, Cancelled, ReconnectFailed }
public readonly record struct HostChanged(long Previous, long Current, long Epoch, long WorldRevision);
public readonly record struct RecoveryError(RecoveryFailure Code, string Detail);
public sealed record RecoveryPlan<TWorld>(long Player, WorldHead Target, TWorld World)
{
    public bool IsHost => Target.Session.Host == Player;
}

/// <summary>Proof of the actual EMI endpoint after the game has restored its local bindings.</summary>
public readonly record struct Reconnected(HostSession Session, string ContractHash)
{
    public static Reconnected From(Client client) => client.IsConnect && !client.IsServerSide && client.Settings.Migration != null
        ? new(client.Settings.Migration, client.Configuration.Hash) : throw new InvalidOperationException("No cooperative host");
    public static Reconnected From(Server server) => !server.IsStopping && server.Migration != null
        ? new(server.Migration, server.Configuration.Hash) : throw new InvalidOperationException("Migration disabled");
}

/// <summary>
/// A fixed-roster cooperative game. Only full world checkpoints that have reached the authority are final.
/// The engine rebinds players and objects before returning from the reconnect callback.
/// </summary>
public sealed class CooperativeSession<TWorld>
{
    private readonly SemaphoreSlim _transition = new(1, 1);
    private readonly Roster _roster;
    private readonly Authority _authority;
    private readonly TimeProvider _clock;
    private volatile WorldImage<TWorld> _confirmed;
    private volatile bool _paused;
    public long Player { get; }
    public bool Paused => _paused;
    public WorldHead Head => _confirmed.Head;
    public WorldImage<TWorld> Checkpoint => _confirmed;
    public TWorld Restore() => _confirmed.Restore();
    public event Action<RecoveryCause>? TransferStarted;
    public event Action<HostChanged>? HostChanged;
    public event Action<RecoveryError>? RecoveryFailed;

    public CooperativeSession(long player, Roster roster, Authority authority, WorldImage<TWorld> confirmed,
        TimeProvider? clock = null)
    {
        if (!roster.Members.Any(m => m.Player == player) || !confirmed.Head.Valid(roster))
            throw new ArgumentException("Unknown player or session");
        (Player, _roster, _authority, _confirmed, _clock) =
            (player, roster, authority, confirmed, clock ?? TimeProvider.System);
    }

    /// <summary>A host commits, guests independently verify the same head before installing a local copy.</summary>
    public async Task<bool> ConfirmAsync(WorldImage<TWorld> next, CancellationToken token = default)
    {
        await _transition.WaitAsync(token).ConfigureAwait(false);
        try
        {
            var previous = Head;
            if (_paused || next.Head.Session != previous.Session || !next.Head.Follows(previous, _roster)) return false;
            bool host = Player == previous.Session.Host;
            bool accepted = false;
            try
            {
                accepted = host
                    ? await _authority.TryAdvanceAsync(previous, next.Head, token).ConfigureAwait(false)
                    : await _authority.ReadAsync(token).ConfigureAwait(false) == next.Head;
                if (accepted) _confirmed = next;
                return accepted;
            }
            finally
            {
                // A failed or interrupted commit is ambiguous. Never publish speculative state.
                if (host && !accepted) _paused = true;
            }
        }
        finally { _transition.Release(); }
    }

    private void CheckHost(Server host)
    {
        if (Player != Head.Session.Host || host.Migration != Head.Session || host.Configuration.Hash != Head.ContractHash)
            throw new InvalidOperationException("Not the current host");
    }

    /// <summary>
    /// Stop the old listener and its clients on loss of authority. This check is for liveness.
    /// Final world changes still require ConfirmAsync, including between successful checks.
    /// </summary>
    public async Task<bool> VerifyHostAsync(Server host, TimeSpan timeout, CancellationToken token = default)
    {
        CheckHost(host);
        if (timeout <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(timeout));
        using var timer = new CancellationTokenSource(timeout, _clock);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, timer.Token);
        bool entered = false;
        RecoveryError error = new(RecoveryFailure.NoQuorum, "Host no longer has the agreed checkpoint");
        try
        {
            await _transition.WaitAsync(deadline.Token).ConfigureAwait(false);
            entered = true;
            if (host.IsStopping || Head.Session != host.Migration) return false;
            if (!_paused && await _authority.ReadAsync(deadline.Token).ConfigureAwait(false) == Head) return true;
        }
        catch (OperationCanceledException)
        {
            error = new(token.IsCancellationRequested ? RecoveryFailure.Cancelled : RecoveryFailure.Timeout,
                "Host verification interrupted");
        }
        catch (Exception ex) { error = new(RecoveryFailure.NoQuorum, ex.Message); }
        finally { if (entered) _transition.Release(); }
        if (Head.Session != host.Migration || host.IsStopping) return false;
        _paused = true;
        var stopping = host.StopAsync(DisconnectCode.LostConnection);
        Notify(RecoveryFailed, error);
        await stopping.ConfigureAwait(false);
        return false;
    }

    public static RecoveryCause? Cause(Client connection)
    {
        if (connection.IsServerSide || connection.Settings?.Migration == null || connection.DisconnectReason is not { } end)
            return null;
        return end.Code switch
        {
            DisconnectCode.HostTransfer when end.Source == DisconnectSource.Remote => RecoveryCause.Planned,
            DisconnectCode.LostConnection or DisconnectCode.Timeout or DisconnectCode.GuaranteeLost => RecoveryCause.HostLost,
            _ => null
        };
    }

    public async Task<bool> WatchAsync(Client host, Func<IReadOnlyList<HostCandidate>> candidates,
        Func<RecoveryPlan<TWorld>, CancellationToken, Task<Reconnected>> reconnect, TimeSpan timeout,
        CancellationToken token = default, Func<WorldHead, CancellationToken, Task<WorldImage<TWorld>>>? fetch = null)
    {
        if (host.IsServerSide || host.Settings?.Migration != Head.Session || host.Configuration.Hash != Head.ContractHash)
            throw new InvalidOperationException("The monitored connection must be the current host");
        long epoch = Head.Session.Epoch;
        await host.Completion.WaitAsync(token).ConfigureAwait(false);
        return Cause(host) is { } cause &&
            await RecoverAsync(epoch, cause, candidates(), reconnect, timeout, token, fetch).ConfigureAwait(false);
    }

    /// <summary>
    /// A guest isolated from an otherwise healthy host may rejoin the same generation. The game has
    /// already reconnected and restored bindings. No authority change or HostChanged is implied.
    /// </summary>
    public async Task<bool> ResumeAsync(Reconnected connection, WorldImage<TWorld> checkpoint,
        TimeSpan timeout, CancellationToken token = default)
    {
        if (timeout <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(timeout));
        using var timer = new CancellationTokenSource(timeout, _clock);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, timer.Token);
        bool entered = false;
        try
        {
            await _transition.WaitAsync(deadline.Token).ConfigureAwait(false);
            entered = true;
            var old = Head;
            if (!_paused || old.Session.Host == Player) return false;
            if (connection.Session != old.Session || connection.ContractHash != old.ContractHash ||
                checkpoint.Head.Session != old.Session || checkpoint.Head != old && !checkpoint.Head.Follows(old, _roster))
                return Fail(RecoveryFailure.WrongSession, "Cannot resume this session");
            if (await _authority.ReadAsync(deadline.Token).ConfigureAwait(false) != checkpoint.Head)
                return Fail(RecoveryFailure.NoQuorum, "The original host is no longer confirmed");
            _confirmed = checkpoint;
            _paused = false;
            return true;
        }
        catch (OperationCanceledException)
        {
            return Fail(token.IsCancellationRequested ? RecoveryFailure.Cancelled : RecoveryFailure.Timeout,
                "Rejoining interrupted");
        }
        catch (Exception ex) { return Fail(RecoveryFailure.ReconnectFailed, ex.Message); }
        finally { if (entered) _transition.Release(); }
    }

    public async Task<bool> HandoffAsync(Server oldHost, IReadOnlyList<HostCandidate> candidates,
        Func<RecoveryPlan<TWorld>, CancellationToken, Task<Reconnected>> reconnect, TimeSpan timeout,
        CancellationToken token = default)
    {
        CheckHost(oldHost);
        if (timeout <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(timeout));
        long epoch = Head.Session.Epoch;
        _paused = true;
        await oldHost.StopAsync(DisconnectCode.HostTransfer).ConfigureAwait(false);
        return await RecoverAsync(epoch, RecoveryCause.Planned, candidates, reconnect, timeout, token).ConfigureAwait(false);
    }

    public async Task<bool> RecoverAsync(long lostEpoch, RecoveryCause cause, IReadOnlyList<HostCandidate> candidates,
        Func<RecoveryPlan<TWorld>, CancellationToken, Task<Reconnected>> reconnect, TimeSpan timeout,
        CancellationToken token = default, Func<WorldHead, CancellationToken, Task<WorldImage<TWorld>>>? fetch = null)
    {
        if (timeout <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(timeout));
        using var timer = new CancellationTokenSource(timeout, _clock);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, timer.Token);
        var ct = deadline.Token;
        bool entered = false;
        try
        {
            await _transition.WaitAsync(ct).ConfigureAwait(false);
            entered = true;
            var previous = Head;
            if (lostEpoch != previous.Session.Epoch) return false;
            _paused = true;
            Notify(TransferStarted, cause);
            var head = await _authority.ReadAsync(ct).ConfigureAwait(false);
            if (head == null) return Fail(RecoveryFailure.NoQuorum, "No agreed world head");
            if (head.Session.SessionId != previous.Session.SessionId || head.ContractHash != previous.ContractHash ||
                head.Session.Epoch < previous.Session.Epoch || head.Revision < previous.Revision)
                return Fail(RecoveryFailure.WrongSession, "Mismatched or obsolete world head");

            var checkpoint = _confirmed;
            if (head.Revision != previous.Revision)
            {
                if (fetch == null) return Fail(RecoveryFailure.DifferentWorld, "A more recent full checkpoint is required");
                checkpoint = await fetch(head, ct).WaitAsync(ct).ConfigureAwait(false);
                if (checkpoint.Head != head) return Fail(RecoveryFailure.DifferentWorld, "Unconfirmed checkpoint");
            }
            else if (head.Digest != previous.Digest)
                return Fail(RecoveryFailure.DifferentWorld, "Conflicting checkpoints for the same revision");
            if (head.Session == previous.Session)
            {
                var proposal = _roster.Select(head, candidates);
                if (proposal == null) return Fail(RecoveryFailure.NoCandidate, "No reachable host with a complete checkpoint");
                if (await _authority.TryAdvanceAsync(head, proposal, ct).ConfigureAwait(false)) head = proposal;
                else head = await _authority.ReadAsync(ct).ConfigureAwait(false);
            }
            if (head == null || head.Session == previous.Session)
                return Fail(RecoveryFailure.NoQuorum, "Replacement not authorized");
            if (head.Session.SessionId != previous.Session.SessionId || head.Session.Epoch != previous.Session.Epoch + 1 ||
                head.Session.Host == previous.Session.Host || head.ContractHash != previous.ContractHash)
                return Fail(RecoveryFailure.WrongSession, "Unexpected host, generation or contracts");
            if (head.Digest != checkpoint.Head.Digest || head.Revision != checkpoint.Head.Revision)
                return Fail(RecoveryFailure.DifferentWorld, "World changed during recovery");
            var target = checkpoint.Reassign(head);
            var ready = await reconnect(new(Player, head, target.Restore()), ct).WaitAsync(ct).ConfigureAwait(false);
            if (ready.Session != head.Session || ready.ContractHash != head.ContractHash)
                return Fail(RecoveryFailure.WrongSession, "Unexpected host, generation or contracts");
            if (await _authority.ReadAsync(ct).ConfigureAwait(false) != head)
                return Fail(RecoveryFailure.NoQuorum, "Authority changed during reconnect");
            ct.ThrowIfCancellationRequested();
            _confirmed = target;
            _paused = false;
            Notify(HostChanged, new HostChanged(previous.Session.Host, head.Session.Host, head.Session.Epoch, head.Revision));
            return true;
        }
        catch (OperationCanceledException)
        {
            return Fail(token.IsCancellationRequested ? RecoveryFailure.Cancelled : RecoveryFailure.Timeout,
                "Recovery interrupted");
        }
        catch (Exception ex) { return Fail(RecoveryFailure.ReconnectFailed, ex.Message); }
        finally { if (entered) _transition.Release(); }
    }

    private static void Notify<T>(Action<T>? signal, T value)
    {
        if (signal == null) return;
        foreach (Action<T> observer in signal.GetInvocationList())
        {
            try { observer(value); }
            catch { /* An observer cannot undo a confirmed transition. */ }
        }
    }

    private bool Fail(RecoveryFailure code, string detail)
    {
        Notify(RecoveryFailed, new RecoveryError(code, detail));
        return false;
    }
}
