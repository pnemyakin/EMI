using EMI;
using EMI.Batching;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;
using Sender = Test.SyncInterface.NotificationTests.Sender;

namespace Test.SyncInterface;

[TestClass]
public sealed class BroadcastTests
{
    private static NetworkOptions Manual(int size) => Quiet with { Batching = new RpcBatching(size) };

    [TestMethod, Timeout(15000)]
    public async Task NullPayloadCannotBeMistakenForAnEmptyStagedNotification()
    {
        await using var a = new Pair(Manual(1024));
        await a.Open();
        var target = RpcTarget.Group([a.Local], ISenderRpc.Description());
        Assert.ThrowsException<ArgumentNullException>(() => target.Notify(0, null!));
        Assert.AreEqual(0, a.Local.Load.Sending);
        Assert.IsTrue(a.Link.Sent.IsEmpty);
    }

    [TestMethod, Timeout(15000)]
    public async Task BroadcastPacksOnceIntoTwoOpenBatchesWithoutPerCallAllocation()
    {
        await using var a = new Pair(Manual(4096));
        await using var b = new Pair(Manual(4096));
        await a.Open();
        await b.Open();
        var left = new Sender();
        var right = new Sender();
        using var first = ISenderRpc.Bind(a.Peer, left);
        using var second = ISenderRpc.Bind(b.Peer, right);
        var proxy = ISenderRpc.Broadcast([a.Local, b.Local, a.Local]);
        int reads = 0;
        var value = new ObservedValue(() => ++reads);
        proxy.Record(value);
        proxy.Empty();
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 1; i <= 32; ++i)
        {
            value.Value = i;
            proxy.Record(value);
            proxy.Empty();
        }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.AreEqual(0L, allocated);
        Assert.AreEqual(33, reads);
        Assert.IsTrue(a.Link.Sent.IsEmpty && b.Link.Sent.IsEmpty);
        a.Local.Flush();
        b.Local.Flush();
        await Until(() => left.Calls.Count == 66 && right.Calls.Count == 66 &&
            a.Local.BufferedBytes == 0 && b.Local.BufferedBytes == 0);
        int[] expected = Enumerable.Range(0, 33).SelectMany(i => new[] { i, 0 }).ToArray();
        CollectionAssert.AreEqual(expected, left.Calls.ToArray());
        CollectionAssert.AreEqual(expected, right.Calls.ToArray());
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(0)]
    [DataRow(252)]
    [DataRow(253)]
    public async Task BroadcastSharesOneFallbackAcrossSmallAndDisabledBatches(int length)
    {
        await using var batch = new Pair(Manual(1024));
        await using var small = new Pair(Manual(7));
        await using var direct = new Pair(Quiet);
        await batch.Open();
        await small.Open();
        await direct.Open();
        var a = new Sender();
        var b = new Sender();
        var c = new Sender();
        using var first = ISenderRpc.Bind(batch.Peer, a);
        using var second = ISenderRpc.Bind(small.Peer, b);
        using var third = ISenderRpc.Bind(direct.Peer, c);
        var proxy = ISenderRpc.Broadcast([batch.Local, small.Local, direct.Local]);
        var holds = new[] { new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
        var wires = new[] { small.Link, direct.Link };
        var sent = new ReadOnlyMemory<byte>[2];
        int ready = 0;
        for (int i = 0; i < wires.Length; ++i)
        {
            int index = i;
            wires[i].SendHook = async (data, _, token) =>
            {
                sent[index] = data;
                Interlocked.Increment(ref ready);
                await holds[index].Task.WaitAsync(token);
                wires[index].Deliver(data.ToArray());
            };
        }
        try
        {
            byte[] expected = Enumerable.Range(1, length).Select(i => (byte)i).ToArray();
            byte[] source = expected.ToArray();
            proxy.Bytes(new RpcBytes(source));
            Array.Clear(source);
            await Until(() => Volatile.Read(ref ready) == 2);
            // Equal ReadOnlyMemory values require the same underlying array, offset and length.
            Assert.IsTrue(sent[0].Equals(sent[1]));
            Assert.AreEqual(length + 6, sent[0].Length);
            Assert.IsTrue(batch.Link.Sent.IsEmpty);
            holds[1].SetResult();
            batch.Local.Flush();
            await Until(() => c.Messages.Count == 1 && a.Messages.Count == 1 && direct.Local.Load.Sending == 0);
            Assert.AreEqual(1, small.Local.Load.Sending);
            CollectionAssert.AreEqual(expected, sent[0][6..].ToArray());
            holds[0].SetResult();
            await Until(() => b.Messages.Count == 1 && small.Local.Load.Sending == 0 && batch.Local.BufferedBytes == 0);
            foreach (var target in new[] { a, b, c }) CollectionAssert.AreEqual(expected, target.Messages.Single());
        }
        finally
        {
            foreach (var wire in wires) wire.SendHook = null;
            foreach (var hold in holds) hold.TrySetResult();
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task BroadcastKeepsOrderPerSessionAfterReentryAndIsolatesRecipientErrors()
    {
        await using var batch = new Pair(Manual(1024));
        await using var small = new Pair(Manual(7) with { MaxPacketAcceptSize = 128 });
        await batch.Open();
        await small.Open();
        var a = new Sender();
        var b = new Sender();
        using var first = ISenderRpc.Bind(batch.Peer, a);
        using var second = ISenderRpc.Bind(small.Peer, b);
        var proxy = ISenderRpc.Broadcast([batch.Local, small.Local]);
        ISenderRpc.Remote(batch.Local).Empty();
        var throwing = new ObservedValue(() =>
        {
            proxy.Record(new() { Value = 41 });
            throw new InvalidDataException("Failed after a nested broadcast");
        });
        Assert.ThrowsException<InvalidDataException>(() => proxy.Record(throwing));
        proxy.Record(new() { Value = 42 });
        var error = Assert.ThrowsException<AggregateException>(() => proxy.Bytes(new RpcBytes(new byte[123])));
        Assert.AreEqual(1, error.InnerExceptions.Count);
        StringAssert.Contains(error.InnerExceptions.Single().Message, small.Local.Id.ToString());
        batch.Local.Flush();
        await Until(() => a.Calls.Count == 3 && a.Messages.Count == 1 && b.Calls.Count == 2 &&
            batch.Local.BufferedBytes == 0 && small.Local.Load.Sending == 0);
        CollectionAssert.AreEqual(new[] { 0, 41, 42 }, a.Calls.ToArray());
        CollectionAssert.AreEqual(new[] { 41, 42 }, b.Calls.ToArray());
        Assert.IsTrue(b.Messages.IsEmpty);
        Assert.IsTrue(batch.Local.IsConnect && small.Local.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task BroadcastResolvesDifferentMethodTablesBeforeWriting()
    {
        await using var a = new Pair(Manual(1024));
        await a.Open();
        var extra = new ContractDescriptor("000_first", Enumerable.Range(1, 256)
            .Select(i => new MethodDescriptor($"M{i}", "int", null, RpcCompletion.Notification, FixedSize: 4))
            .ToArray());
        var other = new NetworkConfigurationBuilder().AddModule(EMI.Generated.Test_SyncInterfaceContracts.Instance)
            .AddModule(new ContractModule(extra)).Build();
        Assert.AreNotEqual(Config.IndexWidth, other.IndexWidth);
        using var loop = new Loop();
        await using var server = new Server(loop.Service, other, Manual(1024));
        await using var client = new Client(loop.Service, other, Manual(1024));
        server.Start("external");
        Assert.IsTrue(await client.Connect("second"));
        var peer = await server.Accept().WaitAsync(TimeSpan.FromSeconds(3));
        var left = new Sender();
        var right = new Sender();
        using var first = ISenderRpc.Bind(a.Peer, left);
        using var second = ISenderRpc.Bind(peer, right);
        int reads = 0;
        var proxy = ISenderRpc.Broadcast([a.Local, client, a.Local]);
        proxy.Record(new ObservedValue(() => ++reads) { Value = 37 });
        Assert.AreEqual(1, reads);
        a.Local.Flush();
        client.Flush();
        await Until(() => left.Calls.Count == 1 && right.Calls.Count == 1 &&
            a.Local.BufferedBytes == 0 && client.BufferedBytes == 0);
        Assert.AreEqual(37, left.Calls.Single());
        Assert.AreEqual(37, right.Calls.Single());
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow(false, false)]
    [DataRow(false, true)]
    [DataRow(true, false)]
    [DataRow(true, true)]
    public async Task BroadcastFastChoosesOnceBeforePackingEvenWhenQueuesAreFull(bool leftFull, bool rightFull)
    {
        static NetworkOptions Options(bool full) => Manual(4096) with { Limits = new() { SendQueue = full ? 1 : 8 } };
        await using var a = new Pair(Options(leftFull));
        await using var b = new Pair(Options(rightFull));
        await a.Open();
        await b.Open();
        var left = new Sender();
        var right = new Sender();
        using var first = ISenderRpc.Bind(a.Peer, left);
        using var second = ISenderRpc.Bind(b.Peer, right);
        var proxy = ISenderRpc.Broadcast([a.Local, b.Local]);
        proxy.Skip(new() { Value = 1 }); // Reserve one send slot for each open batch.
        int reads = 0;
        var observed = new ObservedValue(() => ++reads) { Value = 2 };
        proxy.Skip(observed);
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 32; ++i) proxy.Skip(observed);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.AreEqual(0L, allocated);
        Assert.AreEqual(leftFull && rightFull ? 0 : 33, reads);
        Assert.AreEqual(leftFull ? 33L : 0L, a.Local.Load.FastSkipped);
        Assert.AreEqual(rightFull ? 33L : 0L, b.Local.Load.FastSkipped);
        a.Local.Flush();
        b.Local.Flush();
        await Until(() => left.Calls.Count == (leftFull ? 1 : 34) && right.Calls.Count == (rightFull ? 1 : 34) &&
            a.Local.BufferedBytes == 0 && b.Local.BufferedBytes == 0);
        Assert.AreEqual(1, left.Calls.Count(x => x == 1));
        Assert.AreEqual(1, right.Calls.Count(x => x == 1));
        Assert.AreEqual(leftFull ? 0 : 33, left.Calls.Count(x => x == 2));
        Assert.AreEqual(rightFull ? 0 : 33, right.Calls.Count(x => x == 2));
    }

    [TestMethod, Timeout(15000)]
    public async Task MixedFastSelectionSurvivesReentryWriterFailureAndConcurrentUse()
    {
        await using var a = new Pair(Manual(4096) with { Limits = new() { SendQueue = 1 } });
        await using var b = new Pair(Manual(4096));
        await a.Open();
        await b.Open();
        var left = new Sender();
        var right = new Sender();
        using var first = ISenderRpc.Bind(a.Peer, left);
        using var second = ISenderRpc.Bind(b.Peer, right);
        var proxy = ISenderRpc.Broadcast([a.Local, b.Local]);
        proxy.Skip(new() { Value = 0 });
        var throwing = new ObservedValue(() =>
        {
            proxy.Skip(new() { Value = 1 });
            throw new InvalidDataException("Failed after a nested Fast broadcast");
        });
        Assert.ThrowsException<InvalidDataException>(() => proxy.Skip(throwing));

        const int count = 128;
        Parallel.For(0, count, i => proxy.Skip(new() { Value = i + 2 }));
        Assert.AreEqual(count + 2L, a.Local.Load.FastSkipped);
        Assert.AreEqual(0L, b.Local.Load.FastSkipped);
        a.Local.Flush();
        b.Local.Flush();
        await Until(() => left.Calls.Count == 1 && right.Calls.Count == count + 2 &&
            a.Local.BufferedBytes == 0 && b.Local.BufferedBytes == 0);
        Assert.AreEqual(0, left.Calls.Single());
        CollectionAssert.AreEquivalent(Enumerable.Range(0, count + 2).ToArray(), right.Calls.ToArray());
    }
}
