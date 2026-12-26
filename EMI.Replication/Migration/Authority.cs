using System.Buffers.Binary;
using System.Security.Cryptography;

namespace EMI.Replication.Migration;

public readonly record struct Participant(long Player, bool CanHost);
public readonly record struct HostCandidate(long Player, bool Listening, WorldHead? CompleteWorld);

/// <summary>Immutable agreed membership. Its order also specifies successor preference.</summary>
public sealed class Roster
{
    public long Version { get; }
    public string Hash { get; }
    public IReadOnlyList<Participant> Members { get; }

    public Roster(long version, params Participant[] members)
    {
        if (version <= 0 || members.Length == 0 || members.Any(p => p.Player <= 0) ||
            members.Select(p => p.Player).Distinct().Count() != members.Length)
            throw new ArgumentException("Expected a version and unique positive player identifiers");
        Version = version;
        Members = Array.AsReadOnly(members.ToArray());
        byte[] manifest = new byte[checked(8 + Members.Count * 9)];
        BinaryPrimitives.WriteInt64LittleEndian(manifest, Version);
        int position = 8;
        foreach (var member in Members)
        {
            BinaryPrimitives.WriteInt64LittleEndian(manifest.AsSpan(position), member.Player);
            manifest[position + 8] = member.CanHost ? (byte)1 : (byte)0;
            position += 9;
        }
        Hash = Convert.ToHexString(SHA256.HashData(manifest));
    }

    public HostSession Session(Guid session, long host, long epoch = 1)
    {
        if (session == Guid.Empty || epoch < 1 || !Members.Any(m => m.Player == host && m.CanHost))
            throw new ArgumentException("Unknown host, epoch or session");
        return new(session, host, epoch, Version, Hash);
    }

    internal bool Accepts(HostSession session) => session.SessionId != Guid.Empty && session.Epoch > 0 &&
        session.RosterVersion == Version && session.RosterHash == Hash &&
        Members.Any(m => m.Player == session.Host && m.CanHost);

    public WorldHead? Select(WorldHead previous, IReadOnlyList<HostCandidate> candidates)
    {
        if (!Accepts(previous.Session)) throw new ArgumentException("Different roster");
        foreach (var member in Members)
        {
            if (!member.CanHost || member.Player == previous.Session.Host) continue;
            foreach (var candidate in candidates)
                if (candidate.Player == member.Player && candidate.Listening && candidate.CompleteWorld == previous)
                    return previous with
                    {
                        Session = previous.Session with { Host = member.Player, Epoch = checked(previous.Session.Epoch + 1) }
                    };
        }
        return null;
    }
}

public sealed record WorldHead(HostSession Session, long Revision, string Digest, string ContractHash)
{
    internal bool Valid(Roster roster) => roster.Accepts(Session) && Revision >= 0 &&
        Digest is { Length: 64 } && Digest.All(char.IsAsciiHexDigit) &&
        ContractHash is { Length: 64 } && ContractHash.All(char.IsAsciiHexDigit);

    internal bool Follows(WorldHead old, Roster roster) =>
        Valid(roster) && Session.SessionId == old.Session.SessionId && ContractHash == old.ContractHash &&
        (Session == old.Session && Revision > old.Revision ||
         Session.Host != old.Session.Host && Session.Epoch - 1 == old.Session.Epoch &&
            Revision == old.Revision && Digest == old.Digest);
}

/// <summary>One authenticated endpoint per agreed voter, or an independent linearizable lobby.</summary>
public interface IMigrationWitness
{
    ValueTask<WorldHead?> ReadAsync(CancellationToken cancellation);
    ValueTask<bool> CompareExchangeAsync(WorldHead expected, WorldHead next, CancellationToken cancellation);
}

/// <summary>
/// Server side of a witness. Share one instance across its connections. The authorization callback
/// checks the authenticated actor and the old host's handoff or expiry. Persist before acknowledging.
/// </summary>
public sealed class WitnessStore
{
    private readonly object _gate = new();
    private readonly Roster _roster;
    private readonly Action<WorldHead> _persist;
    private WorldHead _current;
    public WorldHead Current { get { lock (_gate) return _current; } }

    public WitnessStore(Roster roster, WorldHead initial, Action<WorldHead> persist)
    {
        if (!initial.Valid(roster)) throw new ArgumentException("Invalid initial world");
        ArgumentNullException.ThrowIfNull(persist);
        (_roster, _current, _persist) = (roster, initial, persist);
    }

    public IMigrationWitness Open(Func<WorldHead, WorldHead, bool> authorize) => new Endpoint(this, authorize);

    private bool Exchange(WorldHead expected, WorldHead next, Func<WorldHead, WorldHead, bool> authorize)
    {
        lock (_gate)
        {
            if (!next.Follows(expected, _roster) || !authorize(expected, next)) return false;
            if (_current == next) return true;
            if (_current != expected) return false;
            _persist(next);
            _current = next;
            return true;
        }
    }

    private sealed class Endpoint(WitnessStore store, Func<WorldHead, WorldHead, bool> authorize) : IMigrationWitness
    {
        public ValueTask<WorldHead?> ReadAsync(CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            return ValueTask.FromResult<WorldHead?>(store.Current);
        }
        public ValueTask<bool> CompareExchangeAsync(WorldHead expected, WorldHead next, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            return ValueTask.FromResult(store.Exchange(expected, next, authorize));
        }
    }
}

/// <summary>
/// A transition succeeds only at the independent lobby or at a majority of the original roster.
/// Missing members are never removed from the denominator.
/// </summary>
public sealed class Authority
{
    private readonly IMigrationWitness[] _voters;
    private readonly int _quorum;
    private readonly Roster _roster;
    private Authority(Roster roster, IMigrationWitness[] voters, int quorum) =>
        (_roster, _voters, _quorum) = (roster, voters, quorum);

    public static Authority Lobby(Roster roster, IMigrationWitness service) =>
        new(roster, [service ?? throw new ArgumentNullException(nameof(service))], 1);

    public static Authority Majority(Roster roster, IReadOnlyDictionary<long, IMigrationWitness> endpoints)
    {
        var voters = roster.Members.Where(p => endpoints.ContainsKey(p.Player))
            .Select(p => endpoints[p.Player]).ToArray();
        if (voters.Any(v => v == null) || voters.Distinct(ReferenceEqualityComparer.Instance).Count() != voters.Length)
            throw new ArgumentException("Expected distinct voter endpoints");
        return new(roster, voters, roster.Members.Count / 2 + 1);
    }

    private static async Task<WorldHead?> Vote(IMigrationWitness endpoint, WorldHead? expected, WorldHead? proposal,
        CancellationToken token)
    {
        try
        {
            if (proposal == null) return await endpoint.ReadAsync(token).ConfigureAwait(false);
            return await endpoint.CompareExchangeAsync(expected!, proposal, token).ConfigureAwait(false) ? proposal : null;
        }
        catch (Exception ex) when (ex is IOException or TimeoutException or OperationCanceledException or RpcException)
        { return null; }
    }

    private async Task<WorldHead?> Collect(WorldHead? expected, WorldHead? next, CancellationToken cancellation)
    {
        cancellation.ThrowIfCancellationRequested();
        if (_voters.Length < _quorum) return null;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellation);
        var answers = _voters.Select(v => Vote(v, expected, next, stop.Token)).ToList();
        var counts = new Dictionary<WorldHead, int>();
        try
        {
            while (answers.Count > 0)
            {
                var ready = await Task.WhenAny(answers).WaitAsync(cancellation).ConfigureAwait(false);
                answers.Remove(ready);
                var result = await ready.ConfigureAwait(false);
                cancellation.ThrowIfCancellationRequested();
                if (result == null || !result.Valid(_roster)) continue;
                int count = counts[result] = counts.GetValueOrDefault(result) + 1;
                if (count >= _quorum) return result;
            }
            cancellation.ThrowIfCancellationRequested();
            return null;
        }
        finally { await stop.CancelAsync().ConfigureAwait(false); }
    }

    public Task<WorldHead?> ReadAsync(CancellationToken cancellation = default) => Collect(null, null, cancellation);

    public async Task<bool> TryAdvanceAsync(WorldHead expected, WorldHead next, CancellationToken cancellation = default)
    {
        if (!expected.Valid(_roster) || !next.Follows(expected, _roster))
            throw new ArgumentException("Invalid change of world or host");
        return await Collect(expected, next, cancellation).ConfigureAwait(false) == next;
    }
}
