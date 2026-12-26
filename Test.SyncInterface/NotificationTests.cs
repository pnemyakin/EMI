using EMI;
using EMI.Batching;
using EMI.NetTCP;
using EMI.Network;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class NotificationTests
{
    private static NetworkOptions Manual(int size) => Quiet with { Batching = new RpcBatching(size) };

    [TestMethod, Timeout(15000)]
    public async Task ReusingAnOpenBatchNeedsNoPerCallAllocation()
    {
        await using var p = new Pair(Manual(4096));
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        ReadOnlySpan<byte> bytes = [90, 91];
        proxy.Move(0, 1, 2, 3);
        proxy.Peek(new RpcBytes(bytes));
        var held = p.Local.BufferedBytes;
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 1; i <= 32; ++i)
        {
            proxy.Move(i, 1, 2, 3);
            proxy.Peek(new RpcBytes(bytes));
        }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.AreEqual(0L, allocated);
        Assert.AreEqual(held, p.Local.BufferedBytes);
        Assert.AreEqual(1, p.Local.Load.Sending);
        Assert.IsTrue(p.Link.Sent.IsEmpty);
        p.Local.Flush();
        await Until(() => game.Calls.Count == 66 && p.Local.BufferedBytes == 0);
        Assert.AreEqual(33, game.Calls.Count(n => n == 90));
        Assert.AreEqual(1, p.Link.Sent.Count);
    }

    [TestMethod, Timeout(15000)]
    public async Task ScratchBoundaryAndPooledBodiesCanShareABatch()
    {
        await using var p = new Pair(Manual(1024));
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        // The serialized byte count occupies four bytes.
        var bytes = new byte[253];
        bytes[0] = 45;
        proxy.Peek(new RpcBytes(bytes.AsSpan(0, 252)));
        bytes[0] = 46;
        proxy.Peek(new RpcBytes(bytes));
        bytes[0] = 47;
        p.Local.Flush();
        await Until(() => game.Calls.Count == 2 && p.Local.BufferedBytes == 0);
        CollectionAssert.AreEquivalent(new[] { 45, 46 }, game.Calls.ToArray());
        Assert.AreEqual(1 + 4 + 2 + 256 + 4 + 2 + 257, p.Link.Sent.Single().Length);
    }

    [TestMethod, Timeout(15000)]
    public async Task RejectedBatchEntryHasItsOwnStorageUntilTransportReturns()
    {
        await using var p = new Pair(Manual(22) with { MaxPacketAcceptSize = 128 });
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        byte[] source = Enumerable.Range(1, 123).Select(i => (byte)i).ToArray();
        byte[] expected = source[..122];
        p.Link.SendHook = async (data, _, token) =>
        {
            entered.SetResult();
            await hold.Task.WaitAsync(token);
            CollectionAssert.AreEqual(expected, data[6..].ToArray());
            p.Link.Deliver(data.ToArray());
        };
        try
        {
            Assert.ThrowsException<ArgumentOutOfRangeException>(() => proxy.Peek(new RpcBytes(source)));
            Assert.AreEqual(0L, p.Local.BufferedBytes);
            proxy.Peek(new RpcBytes(source.AsSpan(0, 122)));
            Array.Clear(source);
            await entered.Task;
            Assert.AreEqual(128L, p.Local.Load.SendBytes);
            hold.SetResult();
            await Until(() => game.Calls.Count == 1 && p.Local.BufferedBytes == 0);
            Assert.AreEqual(1, game.Calls.Single());
        }
        finally { hold.TrySetResult(); p.Link.SendHook = null; }
    }

    [TestMethod, Timeout(15000)]
    public async Task AThrowingGetterMaySendWithoutLeavingAHoleOrConsumingAnOrderNumber()
    {
        await using var p = new Pair(Manual(128));
        await p.Open();
        var game = new Sender();
        using var binding = ISenderRpc.Bind(p.Peer, game);
        var proxy = ISenderRpc.Remote(p.Local);
        proxy.Empty();
        var argument = new ObservedValue(() =>
        {
            proxy.Record(new() { Value = 20 });
            throw new InvalidOperationException("packing failed");
        });
        Assert.ThrowsException<InvalidOperationException>(() => proxy.Record(argument));
        proxy.Record(new() { Value = 21 });
        p.Local.Flush();
        await Until(() => game.Calls.Count == 3 && p.Local.BufferedBytes == 0);
        CollectionAssert.AreEqual(new[] { 0, 20, 21 }, game.Calls.ToArray());
        Assert.AreEqual(1 + 14 + 2 * 18, p.Link.Sent.Single().Length);
    }

    internal sealed class Sender : ISender
    {
        internal readonly System.Collections.Concurrent.ConcurrentQueue<int> Calls = [];
        internal readonly System.Collections.Concurrent.ConcurrentQueue<byte[]> Messages = [];
        internal OwnedBlock? Held;
        internal EMI.NGC.RawBuffer LastRaw;
        public void Take(OwnedBlock block) => Held = block;
        public void Read(EMI.NGC.RawBuffer data)
        {
#pragma warning disable EMI8003 // Deliberately keep a stale copy to check its lifetime after dispatch.
            LastRaw = data;
#pragma warning restore EMI8003
            Calls.Enqueue(data.Span[0]);
        }
        public void Bytes(scoped RpcBytes value) => Messages.Enqueue(value.Span.ToArray());
        public void Skip(ObservedValue argument) => Calls.Enqueue(argument.Value);
        public void Restricted(ObservedValue argument) => Calls.Enqueue(argument.Value);
        public void Empty() => Calls.Enqueue(0);
        public void Record(ObservedValue argument) => Calls.Enqueue(argument.Value);
    }

    [TestMethod, Timeout(15000)]
    public async Task RejectionAndSerializerErrorsReleaseTheExclusivePacket()
    {
        await using var p = new Pair(Quiet with { Limits = new() { SendQueue = 1 } });
        await p.Open();
        var game = new Sender();
        using var binding = ISenderRpc.Bind(p.Peer, game);
        var proxy = ISenderRpc.Remote(p.Local);
        int reads = 0;
        var throwing = new ObservedValue(() => { ++reads; throw new InvalidDataException(); });
        Assert.ThrowsException<InvalidOperationException>(() => ISenderRpc.Remote(p.Peer).Restricted(throwing));
        Assert.AreEqual(0, reads);
        Assert.ThrowsException<InvalidDataException>(() => proxy.Record(throwing));
        Assert.AreEqual(1, reads);
        Assert.AreEqual(0L, p.Local.BufferedBytes);
        Assert.AreEqual(0, p.Local.Load.Sending);

        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        p.Link.SendHook = async (data, _, token) =>
        {
            entered.SetResult();
            await hold.Task.WaitAsync(token);
            p.Link.Deliver(data.ToArray());
        };
        try
        {
            proxy.Record(new() { Value = 1 });
            await entered.Task;
            var held = p.Local.BufferedBytes;
            Assert.IsTrue(held > 0);
            proxy.Skip(throwing);
            ISenderRpc.Broadcast([p.Local]).Skip(throwing);
            Assert.AreEqual(1, reads);
            Assert.AreEqual(2L, p.Local.Load.FastSkipped);
            var rejected = Assert.ThrowsException<RpcException>(() => proxy.Record(new() { Value = 99 }));
            Assert.AreEqual(RpcError.RpcBusy, rejected.Code);
            Assert.AreEqual(held, p.Local.BufferedBytes);
            p.Link.SendHook = null;
            hold.SetResult();
            await Until(() => game.Calls.Count == 1 && p.Local.Load.Sending == 0);
            proxy.Record(new() { Value = 2 });
            await Until(() => game.Calls.Count == 2 && p.Local.BufferedBytes == 0);
            CollectionAssert.AreEqual(new[] { 1, 2 }, game.Calls.ToArray());
        }
        finally { hold.TrySetResult(); p.Link.SendHook = null; }
    }

    [TestMethod, Timeout(15000)]
    public async Task WaitingOneWayOwnsItsBodyUntilSubmissionOrCancellation()
    {
        await using var p = new Pair(Quiet with { Limits = new() { SendQueue = 1 } });
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        p.Link.SendHook = async (data, _, token) =>
        {
            entered.SetResult();
            await hold.Task.WaitAsync(token);
            p.Link.Deliver(data.ToArray());
        };
        try
        {
            proxy.Move(9, 1, 2, 3);
            await entered.Task;
            var held = p.Local.BufferedBytes;
            using var cancel = new CancellationTokenSource();
            var waiting = proxy.Upload([7, 8, 9], cancel.Token);
            Assert.IsFalse(waiting.IsCompleted);
            Assert.IsTrue(p.Local.BufferedBytes > held);
            cancel.Cancel();
            try { await waiting; Assert.Fail("Cancelled send unexpectedly completed"); }
            catch (OperationCanceledException) { }
            Assert.AreEqual(held, p.Local.BufferedBytes);

            byte[] data = [1, 2, 3];
            var accepted = proxy.Upload(data);
            Assert.IsFalse(accepted.IsCompleted);
            Array.Fill(data, (byte)99);
            p.Link.SendHook = null;
            hold.SetResult();
            await accepted;
            await game.Entered.Task;
            CollectionAssert.AreEqual(new byte[] { 1, 2, 3 }, game.Bytes!);
            await Until(() => p.Local.Load.Sending == 0 && p.Local.BufferedBytes == 0);
            Assert.AreEqual(1, p.Link.Sent.Count);
        }
        finally
        {
            p.Link.SendHook = null;
            hold.TrySetResult();
            game.Release.TrySetResult();
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task MalformedBatchSuffixReleasesQueuedInputBeforeThePumpRuns()
    {
        var pump = new PumpDispatcher();
        await using var p = new Pair(Manual(128) with { Dispatcher = pump });
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        p.Link.Intercept = frame => frame[0] == 8;
        p.Proxy.Move(5, 1, 2, 3);
        p.Local.Flush();
        await Until(() => p.Local.Load.Sending == 0);
        // Keep the valid record and append a truncated length field.
        p.Link.Deliver([.. p.Link.Sent.Single(), 5, 0]);
        await p.Peer.Completion;
        Assert.AreEqual(DisconnectCode.ProtocolViolation, p.Peer.DisconnectReason!.Code);
        Assert.AreEqual(1, pump.PendingCount);
        Assert.AreEqual(0, p.Peer.Load.Queued);
        Assert.AreEqual(0L, p.Peer.Load.QueuedBytes);
        Assert.AreEqual(0L, p.Peer.BufferedBytes);
        Assert.AreEqual(0L, p.Server.BufferedBytes);
        pump.Pump();
        Assert.AreEqual(0, game.Calls.Count);
        Assert.AreEqual(0L, p.Server.BufferedBytes);
    }

    [TestMethod, Timeout(15000)]
    public async Task ReverseDeclarationOrderDoesNotChangeInvocationOrPermitAnotherAddress()
    {
        await using var p = new Pair(Quiet);
        await p.Open();
        var original = ISenderRpc.Description();
        var reverse = original.Methods.OrderByDescending(m => m.Signature, StringComparer.Ordinal).ToArray();
        var calls = new System.Collections.Concurrent.ConcurrentQueue<(string Name, int Size)>();
        RpcImplementation Make(MethodDescriptor[] methods)
        {
            var invokers = methods.Select(method => new RpcInvoker(invocation =>
            {
                var size = invocation.Body.Length;
                invocation.Decoded(true);
                calls.Enqueue((method.Signature.Split('(')[0], size));
                return default;
            })).ToArray();
            return new(new ContractDescriptor(original.Name, methods), this, invokers, static _ => true);
        }

        // Matching the method count alone cannot compensate for a missing signature.
        var duplicate = reverse.ToArray();
        duplicate[0] = duplicate[1];
        Assert.ThrowsException<InvalidOperationException>(() => p.Peer.Bind(Make(duplicate)));
        using var root = p.Peer.Bind(Make(reverse));
        using var other = p.Peer.Bind(Make(reverse), 2);
        Assert.AreEqual(default(RpcAddress), root.Address);
        var proxy = ISenderRpc.Remote(p.Local);
        proxy.Empty();
        proxy.Record(new() { Value = 53 });
        ISenderRpc.Remote(p.Local, other.Address).Bytes(new RpcBytes([1, 2, 3]));
        await Until(() => calls.Count == 3);
        CollectionAssert.AreEquivalent(new[] { ("Empty", 0), ("Record", 4), ("Bytes", 7) }, calls.ToArray());
        await Rejected(IMovementRpc.Remote(p.Local, other.Address).Health(1), RpcError.HandlerNotRegistered);
        Assert.AreEqual(3, calls.Count);
        Assert.IsTrue(p.Local.IsConnect && p.Peer.IsConnect);
    }

    private sealed class ExternalDispatcher : IRpcDispatcher
    {
        internal readonly System.Collections.Concurrent.ConcurrentQueue<Action> Calls = [];
        public void Post(Action call) => Calls.Enqueue(call);
    }

    [TestMethod, Timeout(15000)]
    public async Task EarlierDispatcherCallbacksCannotClaimAnotherNotification()
    {
        var dispatcher = new ExternalDispatcher();
        await using var p = new Pair(Quiet with { Dispatcher = dispatcher });
        await p.Open();
        var game = new Movement();
        using var root = IMovementRpc.Bind(p.Peer, game);
        async Task<Action> Take()
        {
            await Until(() => dispatcher.Calls.Count != 0);
            Assert.IsTrue(dispatcher.Calls.TryDequeue(out var callback));
            return callback!;
        }

        p.Proxy.Move(1, 1, 2, 3);
        var finished = await Take();
        finished();
        p.Proxy.Move(2, 1, 2, 3);
        var revoked = await Take();
        finished();
        Assert.AreEqual(1, p.Peer.Load.Queued);
        root.Dispose();
        Assert.AreEqual(0, p.Peer.Load.Queued);

        using var replacement = IMovementRpc.Bind(p.Peer, game);
        var remote = IMovementRpc.Remote(p.Local, replacement.Address);
        remote.Move(3, 1, 2, 3);
        var pending = await Take();
        Parallel.For(0, 64, i => (i % 2 == 0 ? finished : revoked)());
        Assert.AreEqual(1, p.Peer.Load.Queued);
        CollectionAssert.AreEqual(new[] { 1 }, game.Calls.ToArray());
        Parallel.For(0, 64, _ => pending());
        CollectionAssert.AreEqual(new[] { 1, 3 }, game.Calls.ToArray());
        await Until(() => p.Peer.Load is { Queued: 0, QueuedBytes: 0, Running: 0 } && p.Server.BufferedBytes == 0);
        Assert.IsTrue(p.Local.IsConnect && p.Peer.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task OrdinaryInvokersRetainAStableInvocationAfterReturning()
    {
        var dispatcher = new ExternalDispatcher();
        await using var p = new Pair(Quiet with { Dispatcher = dispatcher });
        await p.Open();
        var game = new Movement();
        using var primary = IMovementRpc.Bind(p.Peer, game);
        var captured = new List<RpcInvocation>();
        RpcInvoker capture = call =>
        {
            captured.Add(call);
            call.Decoded(true);
            return default;
        };
        var description = IMovementRpc.Description();
        var invokers = Enumerable.Repeat(capture, description.Methods.Count).ToArray();
        using var secondary = p.Peer.Bind(new RpcImplementation(description, this, invokers, static _ => true), 1);
        var other = IMovementRpc.Remote(p.Local, secondary.Address);
        for (int i = 0; i < 12; ++i)
        {
            (i % 2 == 0 ? p.Proxy : other).Move(i, 1, 2, 3);
            await Until(() => dispatcher.Calls.Count == 1);
            Assert.IsTrue(dispatcher.Calls.TryDequeue(out var call));
            call!();
        }

        Assert.AreEqual(6, captured.Distinct().Count());
        foreach (var call in captured)
        {
            Assert.AreSame(this, call.Handler);
            Assert.AreSame(p.Peer, call.Client);
            Assert.ThrowsException<ObjectDisposedException>(() => _ = call.Body.Length);
        }
        CollectionAssert.AreEqual(new[] { 0, 2, 4, 6, 8, 10 }, game.Calls.ToArray());
    }

    [TestMethod]
    public void NotificationInvokerCannotBeUsedForARequest()
    {
        var description = IMovementRpc.Description();
        RpcNotificationInvoker stub = static (scoped RpcNotification notification) => notification.Decoded(true);
        var invokers = Enumerable.Repeat<Delegate>(stub, description.Methods.Count).ToArray();
        Assert.ThrowsException<ArgumentException>(() => RpcImplementation.Generated(description, this, invokers, static _ => true));
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false)]
    [DataRow(true)]
    public async Task ReusedWorkersFlowListenerContextAndIsolateHandlerChanges(bool suppress)
    {
        var local = new AsyncLocal<string?> { Value = "listener" };
        Pair StartListener()
        {
            if (!suppress) return new Pair(Quiet);
            using (ExecutionContext.SuppressFlow()) return new Pair(Quiet);
        }

        await using var p = StartListener();
        local.Value = "sender";
        await p.Open();
        var game = new Movement();
        var seen = new System.Collections.Concurrent.ConcurrentQueue<string?>();
        using var root = IMovementRpc.Bind(p.Peer, game, options: new()
        {
            Dispatcher = ThreadPoolDispatcher.Instance,
            SelectGroup = method =>
            {
                seen.Enqueue(local.Value);
                local.Value = "handler";
                return null;
            }
        });
        var remote = p.Proxy;
        for (int i = 0; i < 16; ++i)
        {
            remote.Move(i, 1, 2, 3);
            await Until(() => game.Calls.Count == i + 1 && p.Peer.Load.Running == 0);
        }
        CollectionAssert.AreEqual(Enumerable.Repeat(suppress ? null : "listener", 16).ToArray(), seen.ToArray());
        Assert.AreEqual("sender", local.Value);
    }

    [TestMethod, Timeout(15000)]
    public async Task ReusedNotificationsDoNotRetainRawArgumentsOrReleaseTransferredBlocks()
    {
        var dispatcher = new ExternalDispatcher();
        await using var p = new Pair(Quiet with { Dispatcher = dispatcher });
        await p.Open();
        var sender = new Sender();
        using var root = ISenderRpc.Bind(p.Peer, sender);
        var proxy = ISenderRpc.Remote(p.Local);
        async Task RunNext()
        {
            await Until(() => dispatcher.Calls.Count != 0);
            Assert.IsTrue(dispatcher.Calls.TryDequeue(out var callback));
            callback!();
        }

        var storage = System.Buffers.MemoryPool<byte>.Shared.Rent(32);
        using var input = new OwnedBlock(storage, 32);
        var pattern = Enumerable.Range(1, 32).Select(n => (byte)n).ToArray();
        pattern.CopyTo(storage.Memory.Span);
        proxy.Take(input);
        await RunNext();
        using var held = sender.Held!;
        Assert.IsNotNull(held);
        Assert.AreEqual(36L, p.Peer.Load.QueuedBytes);

        using var raw = new EMI.NGC.RawBuffer(17);
        for (byte i = 1; i <= 16; ++i)
        {
            raw.Span.Fill(i);
            proxy.Read(raw);
            await RunNext();
            Assert.IsTrue(sender.LastRaw.IsEmpty);
            Assert.AreEqual(36L, p.Peer.Load.QueuedBytes);
            CollectionAssert.AreEqual(pattern, held.Span.ToArray());
        }
        CollectionAssert.AreEqual(Enumerable.Range(1, 16).ToArray(), sender.Calls.ToArray());
        held.Dispose();
        await Until(() => p.Peer.Load.QueuedBytes == 0 && p.Server.BufferedBytes == 0);
        Assert.IsTrue(p.Local.IsConnect && p.Peer.IsConnect);
    }

    private sealed class LocalContext : SynchronizationContext
    {
        internal readonly System.Collections.Concurrent.ConcurrentQueue<(SendOrPostCallback Run, object? State)> Calls = [];
        public override void Post(SendOrPostCallback d, object? state) => Calls.Enqueue((d, state));
    }

    [TestMethod, Timeout(15000)]
    public async Task ContextAndCustomDispatchersKeepControlOfExecution()
    {
        var context = new LocalContext();
        var external = new ExternalDispatcher();
        await using var p = new Pair(Quiet with { Dispatcher = new SynchronizationContextDispatcher(context) });
        await p.Open();
        var game = new Movement();
        using var shared = IMovementRpc.Bind(p.Peer, game);
        using var addressed = IMovementRpc.Bind(p.Peer, game, 1, new() { Dispatcher = external });
        p.Proxy.Move(5, 1, 2, 3);
        IMovementRpc.Remote(p.Local, addressed.Address).Move(6, 1, 2, 3);
        await Until(() => context.Calls.Count == 1 && external.Calls.Count == 1);
        Assert.IsTrue(game.Calls.IsEmpty);
        Assert.IsTrue(external.Calls.TryDequeue(out var first));
        first!();
        Assert.IsTrue(context.Calls.TryDequeue(out var second));
        second.Run(second.State);
        CollectionAssert.AreEqual(new[] { 6, 5 }, game.Calls.ToArray());
        await Until(() => p.Peer.Load.QueuedBytes == 0 && p.Server.BufferedBytes == 0);
    }

    [TestMethod, Timeout(15000)]
    public async Task PumpEvictionAndClearCompleteRequestsAndReleaseEachBufferOnce()
    {
        var pump = new PumpDispatcher(2, PumpOverflowPolicy.DropOldest);
        await using var p = new Pair(Quiet with { Dispatcher = pump });
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var evicted = p.Proxy.Health(1);
        await Until(() => pump.PendingCount == 1);
        int local = 0;
        pump.Post(() => ++local);
        var cleared = p.Proxy.Health(2);
        await Rejected(evicted, RpcError.RpcBusy);
        Assert.AreEqual(2, pump.PendingCount);
        Assert.AreEqual(1, pump.Pump(1));
        Assert.AreEqual(1, local);
        pump.Clear();
        await Rejected(cleared, RpcError.RpcBusy);
        Assert.AreEqual(0, p.Peer.Load.Queued);
        await Until(() => p.Server.BufferedBytes == 0);
        var result = p.Proxy.Health(3);
        await Until(() => pump.PendingCount == 1);
        Assert.AreEqual(1, pump.Pump(TimeSpan.Zero));
        Assert.AreEqual(8, await result);
        Assert.IsTrue(p.Local.IsConnect && p.Peer.IsConnect);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false)]
    [DataRow(true)]
    public async Task ConcurrentSendersDoNotOverwriteEachOther(bool batch)
    {
        await using var p = new Pair(batch ? Manual(512) : Quiet);
        await p.Open();
        var game = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, game);
        var proxy = p.Proxy;
        await Task.WhenAll(Enumerable.Range(0, 4).Select(n => Task.Run(() =>
        {
            for (int i = 0; i < 80; ++i) proxy.Move(n * 80 + i, 1, 2, 3);
            p.Local.Flush();
        })));
        await Until(() => game.Calls.Count == 320 && p.Local.Load.Sending == 0);
        CollectionAssert.AreEquivalent(Enumerable.Range(0, 320).ToArray(), game.Calls.ToArray());
        Assert.AreEqual(0L, p.Local.BufferedBytes);
        Assert.AreEqual(0L, p.Local.Load.SendBytes);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(0, false)]
    [DataRow(1200, false)]
    [DataRow(1200, true)]
    [DataRow(8192, false)]
    [DataRow(8193, false)]
    public async Task TcpKeepsFrameBoundariesAndNegotiatedTransforms(int capacity, bool compress)
    {
        const string endpoint = "127.0.0.1#42319";
        var options = (capacity == 0 ? Quiet : Manual(capacity)) with { UseCompression = compress };
        await using var server = new Server(NetTCPService.Service, Config, options);
        server.Start(endpoint);
        await using var client = new Client(NetTCPService.Service, Config, options);
        Assert.IsTrue(await client.Connect(endpoint));
        var peer = await server.Accept().WaitAsync(TimeSpan.FromSeconds(3));
        Assert.AreEqual(compress, client.Settings.Compression);
        var game = new Sender();
        using var binding = ISenderRpc.Bind(peer, game);
        var proxy = ISenderRpc.Remote(client);
        // The serialized RpcBytes length and one-byte method index make a six-byte envelope.
        foreach (int length in new[] { 0, 14, 252, 253, 1189, 1190, 8181, 8186, 8187, 18000 })
        {
            var bytes = new byte[length];
            new Random(length).NextBytes(bytes);
            byte[] expected = bytes.ToArray();
            proxy.Bytes(new RpcBytes(bytes));
            Array.Clear(bytes);
            client.Flush();
            await Until(() => !game.Messages.IsEmpty && client.Load.Sending == 0);
            Assert.IsTrue(game.Messages.TryDequeue(out var result));
            CollectionAssert.AreEqual(expected, result);
            Assert.AreEqual(0L, client.BufferedBytes);
        }
        Assert.IsTrue(client.IsConnect && peer.IsConnect);
    }
}

[RpcContract]
public interface ISender
{
    void Take(OwnedBlock block);
    void Read(EMI.NGC.RawBuffer data);
    void Bytes(scoped RpcBytes value);
    [Fast] void Skip(ObservedValue argument);
    [OnlyServer] void Restricted(ObservedValue argument);
    [Ordered(32)] void Empty();
    [Ordered(32)] void Record(ObservedValue argument);
}

public struct ObservedValue
{
    private readonly Action? _onRead;
    private int _value;
    public ObservedValue(Action onRead) => _onRead = onRead;
    public int Value
    {
        get { _onRead?.Invoke(); return _value; }
        set => _value = value;
    }
}
