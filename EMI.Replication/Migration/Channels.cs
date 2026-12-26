using EMI.NGC;
using SmartPackager;

namespace EMI.Replication.Migration;

internal struct Stamp
{
    public Guid Session;
    public long Host, Epoch, Revision, Version;
    public string Roster, Digest, Contracts;

    internal static Stamp From(WorldHead head) => new()
    {
        Session = head.Session.SessionId, Host = head.Session.Host, Epoch = head.Session.Epoch,
        Version = head.Session.RosterVersion, Revision = head.Revision, Roster = head.Session.RosterHash,
        Digest = head.Digest, Contracts = head.ContractHash
    };

    internal readonly WorldHead ToHead() => new(new(Session, Host, Epoch, Version, Roster), Revision, Digest, Contracts);
}

internal struct Manifest
{
    public Stamp Head;
    public long[] Players;
    public bool[] Eligible;
    public int Length;
}

[RpcContract("EMI.Migration.World.v1")]
internal interface IWorldArchive
{
    [OnlyServer] Task<Manifest> Describe(Client peer);
    [OnlyServer] Task<RawBuffer> Block(Client peer, string digest, int position, int count);
}

[RpcContract("EMI.Migration.Witness.v1")]
internal interface IVoteChannel
{
    [OnlyServer] Task<Stamp?> Read(CancellationToken token);
    [OnlyServer] Task<bool> Advance(Stamp expected, Stamp next, CancellationToken token);
}

/// <summary>Open on a separate peer or lobby connection. The game binds an authenticated witness endpoint per actor.</summary>
public static class VoteChannel
{
    public static IContractModule Contracts { get; } = new ContractModule(IVoteChannelRpc.Description());

    public static RpcBinding Bind(Client peer, IMigrationWitness witness) =>
        IVoteChannelRpc.Bind(peer, new Service(witness));

    public static IMigrationWitness Connect(Client peer, RpcAddress address = default) =>
        new Remote(IVoteChannelRpc.Remote(peer, address));

    private sealed class Service(IMigrationWitness endpoint) : IVoteChannel
    {
        public async Task<Stamp?> Read(CancellationToken token)
        {
            var head = await endpoint.ReadAsync(token).ConfigureAwait(false);
            return head == null ? null : Stamp.From(head);
        }

        public Task<bool> Advance(Stamp expected, Stamp next, CancellationToken token) =>
            endpoint.CompareExchangeAsync(expected.ToHead(), next.ToHead(), token).AsTask();
    }

    private sealed class Remote(IVoteChannelProxy endpoint) : IMigrationWitness
    {
        public async ValueTask<WorldHead?> ReadAsync(CancellationToken cancellation) =>
            (await endpoint.Read(cancellation).ConfigureAwait(false))?.ToHead();

        public ValueTask<bool> CompareExchangeAsync(WorldHead expected, WorldHead next, CancellationToken cancellation) =>
            new(endpoint.Advance(Stamp.From(expected), Stamp.From(next), cancellation));
    }
}

public sealed record DownloadedWorld<TWorld>(Roster Roster, WorldImage<TWorld> Image);

/// <summary>Optional exchange of a full, confirmed world, independent of the currently loaded scene.</summary>
public static class WorldArchive
{
    public static IContractModule Contracts { get; } = new ContractModule(IWorldArchiveRpc.Description());

    public static IDisposable Publish<TWorld>(Server host, Roster roster, Func<WorldImage<TWorld>> confirmed)
    {
        if (host.Migration == null || !roster.Accepts(host.Migration))
            throw new InvalidOperationException("The server must negotiate this cooperative roster");
        return IWorldArchiveRpc.Share(host, new Service<TWorld>(roster, confirmed));
    }

    private sealed class Service<TWorld>(Roster roster, Func<WorldImage<TWorld>> confirmed) : IWorldArchive
    {
        private WorldImage<TWorld> Current(Client peer)
        {
            var image = confirmed();
            if (peer.Settings.Migration != image.Head.Session || peer.Configuration.Hash != image.Head.ContractHash)
                throw new InvalidOperationException("Checkpoint belongs to another host or session");
            return image;
        }

        public Task<Manifest> Describe(Client peer)
        {
            var image = Current(peer);
            return Task.FromResult(new Manifest
            {
                Head = Stamp.From(image.Head), Length = image.Length,
                Players = roster.Members.Select(p => p.Player).ToArray(),
                Eligible = roster.Members.Select(p => p.CanHost).ToArray()
            });
        }

        public Task<RawBuffer> Block(Client peer, string digest, int position, int count)
        {
            var image = Current(peer);
            if (digest != image.Head.Digest || position < 0 || count <= 0 ||
                count > peer.Settings.SendLimit - 14 || count > image.Length - position)
                throw new InvalidOperationException("Invalid range or superseded checkpoint");
            var buffer = peer.RentBlock(count);
            image.Bytes.Slice(position, count).CopyTo(buffer.Span);
            return Task.FromResult(buffer);
        }
    }

    public static async Task<DownloadedWorld<TWorld>> FetchAsync<TWorld>(Client host, WireCodec<TWorld> codec,
        int maxBytes, Authority authority, int blockSize = 256 * 1024, CancellationToken cancellation = default)
    {
        var session = host.Settings.Migration ?? throw new InvalidOperationException("Migration disabled");
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        var source = IWorldArchiveRpc.Remote(host);
        var manifest = await source.Describe(cancellation).ConfigureAwait(false);
        var head = manifest.Head.ToHead();
        if (manifest.Players == null || manifest.Eligible == null || manifest.Eligible.Length != manifest.Players.Length ||
            head.Session != session || head.ContractHash != host.Configuration.Hash)
            throw new InvalidDataException("Stale host or incompatible manifest");
        var roster = new Roster(head.Session.RosterVersion, manifest.Players
            .Select((id, i) => new Participant(id, manifest.Eligible[i])).ToArray());
        if (!head.Valid(roster)) throw new InvalidDataException("Incorrect roster or checkpoint");
        using var draft = new WorldTransfer<TWorld>(codec, head, manifest.Length, maxBytes);
        int step = Math.Min(blockSize, host.Settings.ReceiveLimit - 14);
        for (int position = 0; position < manifest.Length;)
        {
            int n = Math.Min(step, manifest.Length - position);
            using var block = await source.Block(head.Digest, position, n, cancellation).ConfigureAwait(false);
            if (block.Length != n) throw new InvalidDataException("Incomplete checkpoint block");
            draft.Append(position, block.Span);
            position += n;
        }
        var image = draft.Finish();
        if (await authority.ReadAsync(cancellation).ConfigureAwait(false) != head)
            throw new InvalidOperationException("The downloaded world is no longer confirmed");
        return new(roster, image);
    }
}
