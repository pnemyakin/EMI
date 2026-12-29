using EMI;
using EMI.NetStream;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.SyncInterface;

[TestClass]
public sealed class StreamTests
{
    private static readonly NetworkConfiguration Config = new NetworkConfigurationBuilder()
        .AddModule(StreamContracts.Instance).Build();

    [TestMethod, Timeout(15000)]
    public async Task IndependentPositionsAndAsymmetricLimits()
    {
        using var loop = new Loop();
        var options = SessionTests.Quiet with { MaxPacketAcceptSize = 512, UseCompression = true };
        await using var server = new Server(loop.Service, Config, options);
        server.Start("host");
        await using var client = new Client(loop.Service, Config, options with { MaxPacketAcceptSize = 4096 });
        await client.Connect("user");
        var peer = await server.Accept();
        Assert.AreEqual(511, client.Settings.SendLimit);
        Assert.AreEqual(4095, peer.Settings.SendLimit);
        var warnings = new System.Collections.Concurrent.ConcurrentQueue<RpcWarning>();
        peer.Warning += warnings.Enqueue;
        byte[] source = new byte[9203];
        new Random(42).NextBytes(source);
        using var first = NetStreamHost.Create(peer, new MemoryStream(source));
        using var second = NetStreamHost.Create(peer, new MemoryStream());
        await using var a = await NetStreamRemote.Open(client, first.ID);
        await using var b = await NetStreamRemote.Open(client, second.ID);
        await b.WriteAsync(source);
        Assert.AreEqual(source.Length, b.Length);
        Assert.AreEqual(0L, a.Position);
        byte[] received = new byte[source.Length];
        await a.ReadExactlyAsync(received);
        CollectionAssert.AreEqual(source, received);
        await a.CloseAsync();
        await SessionTests.Until(() => !first.IsOpen);
        Assert.IsTrue(second.IsOpen);
        b.Position = 0;
        await b.ReadExactlyAsync(received);
        CollectionAssert.AreEqual(source, received);
        await b.SetLengthAsync(1024);
        await b.FlushAsync();
        Assert.AreEqual(1024L, b.Length);
        Assert.AreEqual(Config.Hash, client.Configuration.Hash);
        await b.CloseAsync();
        await SessionTests.Until(() => !second.IsOpen && peer.Load.Running == 0);
        Assert.AreEqual(0, warnings.Count, string.Join(", ", warnings));
    }

    private sealed class PausedFile() : MemoryStream(new byte[262144])
    {
        public bool Preserved;
        public readonly TaskCompletionSource Reading = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Cancelled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken token = default)
        {
            using var registration = token.Register(() => Cancelled.TrySetResult());
            buffer.Span.Fill(45);
            Reading.TrySetResult();
            await Release.Task; // Simulates a driver with delayed cancellation.
            Preserved = buffer.Span.IndexOfAnyExcept((byte)45) == -1;
            token.ThrowIfCancellationRequested();
            return buffer.Length;
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task CancelMidReadKeepsTheBufferChargedUntilTheDriverReturns()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, SessionTests.Quiet);
        server.Start("host");
        await using var client = new Client(loop.Service, Config, SessionTests.Quiet);
        Assert.IsTrue(await client.Connect("user"));
        var peer = await server.Accept();
        var source = new PausedFile();
        using var files = new FilesHost(peer, 0, _ => source);
        using var dest = new MemoryStream();
        using var stop = new CancellationTokenSource();
        var download = FileDownloader.Download(client, files.Address, "a", dest, chunkSize: 65536,
            cancellationToken: stop.Token, window: 4);
        try
        {
            await source.Reading.Task;
            stop.Cancel();
            try { await download.WaitAsync(TimeSpan.FromSeconds(2)); Assert.Fail("Unexpected success"); }
            catch (OperationCanceledException) { }
            await source.Cancelled.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await SessionTests.Until(() => files.OpenStreams == 0);
            Assert.IsTrue(source.CanRead && peer.Load.Running >= 1);
            Assert.IsTrue(peer.BufferedBytes >= 65536);
            Assert.AreEqual(0L, dest.Length);
        }
        finally { source.Release.TrySetResult(); }
        await SessionTests.Until(() => !source.CanRead && peer.Load.Running == 0 &&
            peer.BufferedBytes == 0 && client.BufferedBytes == 0 && client.Load.PendingReplies == 0);
        Assert.IsTrue(source.Preserved);
        Assert.IsTrue(client.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task CancelledOpenClosesTheStreamWhenItsDelayedReplyArrives()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, SessionTests.Quiet);
        server.Start("host");
        await using var client = new Client(loop.Service, Config, SessionTests.Quiet);
        Assert.IsTrue(await client.Connect("user"));
        var peer = await server.Accept();
        var source = new MemoryStream([1, 2, 3]);
        using var files = new FilesHost(peer, 0, _ => source, maximumStreams: 1);
        using var destination = new MemoryStream();
        using var stop = new CancellationTokenSource();
        var serverWire = loop.Last.Peer;
        var held = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        serverWire.Intercept = frame => held.TrySetResult(frame);
        var download = FileDownloader.Download(client, files.Address, "a", destination, cancellationToken: stop.Token);
        var response = await held.Task;
        Assert.AreEqual(1, files.OpenStreams);
        stop.Cancel();
        try { await download.WaitAsync(TimeSpan.FromSeconds(1)); Assert.Fail("Open was not cancelled"); }
        catch (OperationCanceledException) { }
        serverWire.Intercept = null;
        serverWire.Deliver(response);
        await SessionTests.Until(() => files.OpenStreams == 0 && !source.CanRead);
        Assert.AreEqual(0L, destination.Length);
        Assert.IsTrue(client.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task CancelledCloseCanStillBeCleanedUp()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, SessionTests.Quiet);
        server.Start("host");
        await using var client = new Client(loop.Service, Config, SessionTests.Quiet);
        Assert.IsTrue(await client.Connect("user"));
        var peer = await server.Accept();
        using var host = NetStreamHost.Create(peer, new MemoryStream());
        var stream = await NetStreamRemote.Open(client, host.ID);
        try { await stream.CloseAsync(new CancellationToken(true)); Assert.Fail("Unexpected success"); }
        catch (OperationCanceledException) { }
        await stream.DisposeAsync();
        await SessionTests.Until(() => !host.IsOpen);
        Assert.IsTrue(client.IsConnect);
    }

    [TestMethod, Timeout(15000)]
    public async Task OnlyUnclaimedFilesExpireAndSlotsAreReservedBeforeResolution()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, SessionTests.Quiet);
        server.Start("host");
        await using var client = new Client(loop.Service, Config, SessionTests.Quiet);
        Assert.IsTrue(await client.Connect("user"));
        var peer = await server.Accept();
        int opened = 0;
        using var files = new FilesHost(peer, 0, _ =>
        {
            Interlocked.Increment(ref opened);
            return new MemoryStream([1, 2, 3]);
        }, maximumStreams: 1, openTimeout: TimeSpan.FromMilliseconds(450));
        var api = IFileSourceRpc.Remote(client, files.Address);
        long abandoned = await api.OpenFile("lost");
        Assert.IsTrue(abandoned > 0);
        await SessionTests.Rejected(api.OpenFile("excess"), RpcError.HandlerFailed);
        Assert.AreEqual(1, opened);
        await SessionTests.Until(() => files.OpenStreams == 0);
        var claimed = await api.OpenFile("active");
        Assert.AreNotEqual(abandoned, claimed);
        await using var remote = await NetStreamRemote.Open(client, claimed);
        await Task.Delay(600);
        Assert.AreEqual(1, files.OpenStreams);
        var data = new byte[3];
        await remote.ReadExactlyAsync(data);
        CollectionAssert.AreEqual(new byte[] { 1, 2, 3 }, data);
        await remote.CloseAsync();
        await SessionTests.Until(() => files.OpenStreams == 0);
    }

    [TestMethod, Timeout(15000)]
    public async Task ReboundCatalogHasFreshAddressAndStreamSupportsSynchronousConsumers()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, SessionTests.Quiet);
        server.Start("host");
        await using var client = new Client(loop.Service, Config, SessionTests.Quiet);
        Assert.IsTrue(await client.Connect("user"));
        var peer = await server.Accept();
        using var previous = new FilesHost(peer, 42, _ => new MemoryStream([1]));
        RpcAddress old = previous.Address;
        Assert.AreNotEqual(42L, old.Value);
        previous.Dispose();
        using var next = new FilesHost(peer, 42, _ => new MemoryStream([2]));
        Assert.AreNotEqual(old, next.Address);
        using var sink = new MemoryStream();
        await SessionTests.Rejected(FileDownloader.Download(client, old, "file", sink), RpcError.HandlerNotRegistered);
        Assert.IsTrue(await FileDownloader.Download(client, next.Address, "file", sink));
        CollectionAssert.AreEqual(new byte[] { 2 }, sink.ToArray());
        using var host = NetStreamHost.Create(peer, new MemoryStream());
        await using var stream = await NetStreamRemote.Open(client, host.ID);
        using var writer = new BinaryWriter(stream, System.Text.Encoding.UTF8, leaveOpen: true);
        writer.Write(42);
        writer.Flush();
        stream.SetLength(6);
        stream.Position = 0;
        using var reader = new BinaryReader(stream, System.Text.Encoding.UTF8, leaveOpen: true);
        Assert.AreEqual(42, reader.ReadInt32());
        Assert.AreEqual(6L, stream.Length);
    }

    [TestMethod, Timeout(15000)]
    public async Task FileWindowAndExactMessageLimit()
    {
        using var loop = new Loop();
        var options = SessionTests.Quiet with { MaxPacketAcceptSize = 2048 };
        await using var server = new Server(loop.Service, Config, options);
        server.Start("host");
        await using var client = new Client(loop.Service, Config, options);
        await client.Connect("player");
        var peer = await server.Accept();
        byte[] file = new byte[100_000];
        new Random(7).NextBytes(file);
        using var files = new FilesHost(peer, 0, name => name == "ok" ? new MemoryStream(file) : null);
        using var destination = new MemoryStream();
        Assert.IsFalse(await FileDownloader.Download(client, files.Address, "missing", destination));
        Assert.IsTrue(await FileDownloader.Download(client, files.Address, "ok", destination, window: 4));
        CollectionAssert.AreEqual(file, destination.ToArray());
        await SessionTests.Until(() => files.OpenStreams == 0);
        Assert.AreEqual(2048, loop.Last.Peer.Sent.Max(b => b.Length));
        await client.SendPacketAsync(new byte[2047]);
        await Assert.ThrowsExceptionAsync<ArgumentOutOfRangeException>(async () => await client.SendPacketAsync(new byte[2048]));
        Assert.IsTrue(client.IsConnect);
    }
}
