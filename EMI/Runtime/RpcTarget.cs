#nullable enable
using System.Buffers;
using System.ComponentModel;
using System.Runtime.CompilerServices;
using SmartPackager;

namespace EMI;

/// <summary>Synchronous writer implemented by the generated notification argument structs.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public interface IRpcBody
{
    int Measure();
    void Write(scoped Span<byte> payload);
}

/// <summary>A generated proxy resolves its methods once, against its connection's immutable table.</summary>
public sealed class RpcTarget
{
    private readonly record struct Destination(Client Client, RegisteredMethod[] Methods);
    private readonly Destination _single;
    private readonly Destination[] _clients = [];
    private readonly RpcAddress _address;
    private readonly bool _group, _commonTable;
    private readonly ContractDescriptor _contract;

    private RpcTarget(Client client, ContractDescriptor contract, RpcAddress address)
    {
        _single = new(client, client.Configuration.Resolve(contract));
        _address = address;
        _contract = contract;
    }

    private RpcTarget(IEnumerable<Client> clients, ContractDescriptor contract, RpcAddress address)
    {
        _address = address;
        _group = true;
        _contract = contract;
        var peers = clients.Distinct().ToArray();
        if (peers.Length == 0) return;

        // A server's peers normally use the same immutable method table.
        var table = peers[0].Configuration;
        var methods = table.Resolve(contract);
        _clients = new Destination[peers.Length];
        _commonTable = true;
        for (int i = 0; i < peers.Length; ++i)
        {
            var peer = peers[i];
            bool common = peer.Configuration == table;
            if (!common) _commonTable = false;
            _clients[i] = new(peer, common ? methods : peer.Configuration.Resolve(contract));
        }
    }

    private readonly List<long>? _skippedSends;

    private RpcTarget(RpcTarget group, Destination[] selected, List<long>? skippedSends)
    {
        _clients = selected;
        _contract = group._contract;
        _address = group._address;
        _group = true;
        _commonTable = group._commonTable;
        _skippedSends = skippedSends;
    }

    public static RpcTarget Single(Client client, ContractDescriptor contract, RpcAddress address = default) =>
        new(client, contract, address);
    public static RpcTarget Group(IEnumerable<Client> clients, ContractDescriptor contract, RpcAddress address = default) =>
        new(clients, contract, address);

#if EMI_PROFILE
    public void ProfilePacked(int ordinal, long start, int bytes) =>
        NetworkProfiler.Active?.Method(_contract.Name, _contract.Methods[ordinal], RpcFlow.Send).Packed(start, bytes);
#endif

    public void CheckSend(int ordinal) => Prepare(ordinal);

    private MethodDescriptor Prepare(int ordinal)
    {
        if (!_group)
        {
            var target = _single;
            var method = target.Methods[ordinal].Method;
            target.Client.CheckOutgoing(method);
            return method;
        }
        var groupMethod = _contract.Methods[ordinal];
        if (groupMethod.RequiresReply) throw new InvalidOperationException("Requests require one destination");
        return groupMethod;
    }

    // Decide once per destination, before size calculation or serialization. The
    // immutable proxy can be reused concurrently, including by overlapping groups.
    public RpcTarget? SelectRecipients(int ordinal)
    {
        var method = Prepare(ordinal);
        if (!_group) return !method.Fast || _single.Client.WantsFast() ? this : null;
        if (_clients.Length == 0) return null;
        if (!method.Fast) return this;
        using var selection = SelectFast(method.Completion == RpcCompletion.Send);
        if (selection.Peers.IsEmpty) return null;
        if (selection.Peers.Length == _clients.Length) return this;
        // A task can outlive the caller. Only the synchronous path may borrow a slice.
        return new RpcTarget(this, selection.Peers.ToArray(), selection.Skipped);
    }

    private readonly ref struct Selection(ReadOnlySpan<Destination> peers, Destination[]? rented = null,
        List<long>? skipped = null)
    {
        internal readonly ReadOnlySpan<Destination> Peers = peers;
        internal readonly List<long>? Skipped = skipped;

        public void Dispose()
        {
            if (rented != null) ArrayPool<Destination>.Shared.Return(rented, clearArray: true);
        }
    }

    private Selection SelectFast(bool reportSkipped)
    {
        bool first = _clients[0].Client.WantsFast();
        for (int i = 1; i < _clients.Length; ++i)
            if (_clients[i].Client.WantsFast() != first)
                return SelectMixed(i, first, reportSkipped);
        return first ? new(_clients) : default;
    }

    private Selection SelectMixed(int split, bool first, bool reportSkipped)
    {
        // Decisions for [0, split) match the first, and split has the opposite result.
        // Never repeat WantsFast: it consumes a sample and accounts for skipped sends.
        var buffer = ArrayPool<Destination>.Shared.Rent(_clients.Length - 1);
        try
        {
            List<long>? skipped = reportSkipped ? new() : null;
            int used = 0;
            for (int i = 0; i < _clients.Length; ++i)
            {
                var d = _clients[i];
                bool keep = i < split ? first : i == split ? !first : d.Client.WantsFast();
                if (keep) buffer[used++] = d;
                else skipped?.Add(d.Client.Id);
            }
            return new(buffer.AsSpan(0, used), buffer, skipped);
        }
        catch
        {
            ArrayPool<Destination>.Shared.Return(buffer, clearArray: true);
            throw;
        }
    }

    private RpcException Rejection(int ordinal) => new(RpcError.RpcBusy, _contract.Name,
        _contract.Methods[ordinal].Signature, _address);

    public Task RejectedSend(int ordinal) => Task.FromException(Rejection(ordinal));

    public RpcPayload Rent(int ordinal, int length)
    {
        if (_group) return RentGroup(ordinal, length, _clients);
        var target = _single;
        return target.Client.Rent(target.Methods[ordinal], _address, length);
    }

    private RpcPayload RentGroup(int ordinal, int length, ReadOnlySpan<Destination> peers)
    {
        CheckGroupSize(ordinal, length, peers);
        var sender = peers[0];
        var budget = sender.Client.Owner?.Buffers;
        return _commonTable ? sender.Client.RentShared(sender.Methods[ordinal], _address, length, budget)
            : new RpcPayload(length, budget: budget);
    }

    private void CheckGroupSize(int ordinal, int length, ReadOnlySpan<Destination> peers)
    {
        foreach (var d in peers)
            if (d.Client.CanFit(d.Methods[ordinal], _address, length)) return;
        var errors = new Exception[peers.Length];
        for (int i = 0; i < peers.Length; ++i)
        {
            var client = peers[i].Client;
            errors[i] = new IOException($"Recipient {client.Id}",
                client.IsConnect ? new ArgumentOutOfRangeException(nameof(length)) : new IOException("Session closed"));
        }
        throw new AggregateException(errors);
    }

    // Do not expose a pooled packet to a serializer. Only its checked destination
    // span is borrowed for the synchronous write.
    [EditorBrowsable(EditorBrowsableState.Never)]
    public void Notify<T>(int ordinal, scoped T writer) where T : struct, IRpcBody, allows ref struct
    {
        if (_group)
        {
            NotifySelectedGroup(ordinal, ref writer);
            return;
        }
        var target = _single;
        target.Client.NotifyOne(target.Methods[ordinal], _address, ref writer);
    }

    private void NotifySelectedGroup<T>(int ordinal, scoped ref T writer) where T : struct, IRpcBody, allows ref struct
    {
        var method = Prepare(ordinal);
        if (_clients.Length == 0) return;
        if (!method.Fast)
        {
            NotifyGroup(ordinal, method, ref writer, _clients);
            return;
        }
        using var selection = SelectFast(false);
        if (!selection.Peers.IsEmpty) NotifyGroup(ordinal, method, ref writer, selection.Peers);
    }

    private void NotifyGroup<T>(int ordinal, MethodDescriptor method, scoped ref T writer, ReadOnlySpan<Destination> peers)
        where T : struct, IRpcBody, allows ref struct
    {
#if EMI_PROFILE
        long packStarted = NetworkProfiler.Timestamp();
#endif
        int length = writer.Measure();
        CheckNotification(method, length);
        if (_commonTable && length <= Client.MaxStackBody && !method.Urgent && peers[0].Client.HasBatch)
        {
            CheckGroupSize(ordinal, length, peers);
            Span<byte> staged = stackalloc byte[length];
            writer.Write(staged);
#if EMI_PROFILE
            ProfilePacked(ordinal, packStarted, length);
#endif
            NotifyGroup(ordinal, peers, null, staged);
            return;
        }
        using var body = RentGroup(ordinal, length, peers);
        writer.Write(body.Span);
#if EMI_PROFILE
        ProfilePacked(ordinal, packStarted, body.Length);
#endif
        NotifyGroup(ordinal, peers, body);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void CheckNotification(MethodDescriptor method, int length)
    {
        if (method.Completion != RpcCompletion.Notification) throw new InvalidOperationException("Expected a notification");
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        if (method.FixedSize >= 0 && length != method.FixedSize)
            throw new InvalidDataException("RPC payload size mismatch.");
    }

    public void Notify(int ordinal, RpcPayload body)
    {
        ArgumentNullException.ThrowIfNull(body);
        if (_group) NotifyGroup(ordinal, _clients, body);
        else
        {
            var target = _single;
            target.Client.Notify(target.Methods[ordinal], _address, body, admitted: true);
        }
    }

    private void NotifyGroup(int ordinal, ReadOnlySpan<Destination> peers, RpcPayload? body,
        scoped ReadOnlySpan<byte> staged = default)
    {
        List<Exception>? failures = null;
        // Only a group with one method table can borrow the same staged record.
        var pending = body == null
            ? new Client.StagedNotification(peers[0].Client, peers[0].Methods[ordinal], _address, staged)
            : default;
        try
        {
            foreach (var d in peers)
            {
                try
                {
                    if (body == null) pending.Send(d.Client);
                    else d.Client.Notify(d.Methods[ordinal], _address, body, admitted: true);
                }
                catch (Exception ex)
                {
                    (failures ??= []).Add(new IOException($"Recipient {d.Client.Id}", ex));
                }
            }
        }
        finally { pending.Dispose(); }
        if (failures != null) throw new AggregateException(failures);
    }

    public Task SendAsync(int ordinal, RpcPayload body, CancellationToken token)
    {
        if (!_group) return _single.Client.SendOneWay(_single.Methods[ordinal], _address, body, token);
        var sends = new Task[_clients.Length + (_skippedSends?.Count ?? 0)];
        int i = 0;
        foreach (var d in _clients) sends[i++] = SendTo(d, ordinal, body, token);
        if (_skippedSends != null)
            foreach (long id in _skippedSends)
                sends[i++] = Task.FromException(new IOException($"Recipient {id}", Rejection(ordinal)));
        return Task.WhenAll(sends);
    }

    private async Task SendTo(Destination d, int ordinal, RpcPayload body, CancellationToken token)
    {
        try { await d.Client.SendOneWay(d.Methods[ordinal], _address, body, token).ConfigureAwait(false); }
        catch (Exception ex) { throw new IOException($"Recipient {d.Client.Id}", ex); }
    }

    public Task RequestAsync(int ordinal, RpcPayload body, CancellationToken token) =>
        RequestAsync(ordinal, body, static (Client _, scoped ref WireReader _) => true, token);

    public Task<T> RequestAsync<T>(int ordinal, RpcPayload body, ReplyReader<T> decode, CancellationToken token)
    {
        if (_group) throw new InvalidOperationException("Requests require one destination");
        return _single.Client.Request(_single.Methods[ordinal], _address, body, decode, token);
    }
}
