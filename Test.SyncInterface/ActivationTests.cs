using EMI;
using EMI.Handshake;
using EMI.MyException;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class ActivationTests
{
    [TestMethod, Timeout(15000)]
    public async Task FullAcceptQueueRejectsBeforeReadyAndSessionCreation()
    {
        using var loop = new Loop();
        var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        loop.Created = channel =>
        {
            if (channel.Peer.Identity != "first") return;
            channel.Peer.SendHook = async (data, _, token) =>
            {
                if (data.Span is [0x17, 0xE1, 4, 5])
                {
                    blocked.TrySetResult();
                    await release.Task.WaitAsync(token);
                }
                channel.Peer.Deliver(data.ToArray());
            };
        };
        int sessions = 0, active = 0;
        await using var server = new Server<Session>(Config, c => new(c, Interlocked.Increment(ref sessions)),
            Quiet, new() { AcceptCapacity = 1 });
        server.ClientConnected += _ => Interlocked.Increment(ref active);
        server.Listen(loop.Service, "source");
        var game = new Movement();
        using var handler = IMovementRpc.Share(server, game);
        async Task Denied(string name)
        {
            await using var denied = new Client(loop.Service, Config, Quiet);
            var rejection = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(() => denied.Connect(name));
            Assert.AreEqual(HandshakeRejectReason.ServerBusy, rejection.Reason);
            Assert.IsFalse(denied.IsConnect);
        }
        await using var first = new Client(loop.Service, Config, Quiet);
        var connecting = first.Connect("first");
        await blocked.Task;
        try
        {
            await Denied("while-reserved");
            Assert.AreEqual(0, sessions);
            Assert.AreEqual(0, active);
        }
        finally { release.TrySetResult(); }
        Assert.IsTrue(await connecting);
        await Until(() => active == 1);
        await Denied("while-full");
        Assert.AreEqual(1, sessions);
        Assert.AreEqual(1, active);
        Assert.AreEqual(1, server.Clients.Count);
        Assert.AreEqual("first", (await server.Accept()).Peer.Source);
        await using var second = new Client(loop.Service, Config, Quiet);
        Assert.IsTrue(await second.Connect("after-accept"));
        Assert.AreEqual("after-accept", (await server.Accept()).Peer.Source);
        await IMovementRpc.Remote(second).Open();
        Assert.AreEqual(2, sessions);
        Assert.AreEqual(1, game.Calls.Count);
    }

    [DataTestMethod, Timeout(15000)]
    [DataRow("accept")]
    [DataRow("cancel")]
    [DataRow("limit")]
    public async Task GamePacketsBeforeFinalReadyAreBoundedAndNeverDispatchedEarly(string mode)
    {
        var held = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var loop = new Loop();
        loop.Created = link => link.Peer.Intercept = frame => frame is [0x17, 0xE1, 4, 5] && held.TrySetResult(frame);
        await using var server = new Server(loop.Service, Config, Quiet);
        server.Start("host");
        var options = Quiet with { Limits = new() { QueuedCalls = 2, QueuedBytes = 20000 } };
        await using var client = new Client(loop.Service, Config, options);
        using var cancel = new CancellationTokenSource();
        var packets = new List<byte[]>();
        client.PacketReceived += packet => { lock (packets) packets.Add(packet.ToArray()); };
        var game = new Movement();
        using var handle = IMovementRpc.Bind(client, game);
        var connecting = client.Connect("user", cancel.Token);
        var peer = await server.Accept();
        var ready = await held.Task;
        var payload = new byte[8191];
        new Random(11).NextBytes(payload);
        await peer.SendPacketAsync(payload);
        IMovementRpc.Remote(peer).Move(7, 1, 2, 3);
        await Until(() => client.BufferedBytes > payload.Length + 1);
        Assert.IsFalse(client.IsConnect || connecting.IsCompleted);
        Assert.AreEqual(0, game.Calls.Count);
        lock (packets) Assert.AreEqual(0, packets.Count);
        if (mode == "accept")
        {
            loop.Last.Peer.Deliver(ready);
            Assert.IsTrue(await connecting);
            await Until(() => { lock (packets) return packets.Count > 0 && game.Calls.Count > 0; });
            CollectionAssert.AreEqual(payload, packets.Single());
            Assert.AreEqual(7, game.Calls.Single());
        }
        else if (mode == "cancel")
        {
            cancel.Cancel();
            try { await connecting; Assert.Fail("Cancelled handshake succeeded"); }
            catch (OperationCanceledException) { }
        }
        else
        {
            await peer.SendPacketAsync(new byte[8]);
            var error = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(() => connecting);
            Assert.AreEqual(HandshakeRejectReason.ServerBusy, error.Reason);
        }
        await Until(() => client.BufferedBytes == 0);
        if (mode != "accept")
        {
            Assert.IsFalse(client.IsConnect);
            Assert.AreEqual(0, game.Calls.Count);
            lock (packets) Assert.AreEqual(0, packets.Count);
        }
    }
}
