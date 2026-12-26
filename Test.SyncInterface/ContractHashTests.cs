using System.Collections.Concurrent;
using EMI;
using EMI.DebugLog;
using EMI.Handshake;
using EMI.MyException;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass]
public sealed class ContractHashTests
{
    private static MethodDescriptor Method(string signature, string schema = "int:4") =>
        new(signature, schema, null, RpcCompletion.Notification);

    private static NetworkConfiguration Build(params ContractDescriptor[] contracts) =>
        new NetworkConfigurationBuilder().AddModule(new ContractModule(contracts)).Build();

    private static (NetworkConfiguration Server, NetworkConfiguration Client) Versions()
    {
        var methods = Enumerable.Range(1, 254).Select(i => Method($"Move{i}")).ToArray();
        // Adding the lobby shifts every method index and changes its wire width.
        var server = Build(new("world", methods), new("inventory", Method("Set(Item)", "Item/Color:v1")));
        var client = Build(new("inventory", Method("Set(Item)", "Item/Color:v2")),
            new("extra.lobby", Method("Join")), new("world", methods.Reverse().ToArray()));
        return (server, client);
    }

    private static void Compare(IReadOnlyDictionary<string, string> expected, IReadOnlyDictionary<string, string> actual)
    {
        var extra = actual.Keys.Except(expected.Keys, StringComparer.Ordinal).ToArray();
        var changed = expected.Keys.Where(key => actual.TryGetValue(key, out var hash) && hash != expected[key]).ToArray();
        CollectionAssert.AreEqual(new[] { "extra.lobby" }, extra);
        CollectionAssert.AreEqual(new[] { "inventory" }, changed);
        Assert.AreEqual(expected["world"], actual["world"]);
    }

    [TestMethod]
    public void SeparateExtraAndChangedContractsWithoutRenumberingNoise()
    {
        var (server, client) = Versions();
        Assert.AreEqual(1, server.IndexWidth);
        Assert.AreEqual(2, client.IndexWidth);
        Assert.AreNotEqual(server.Hash, client.Hash);
        Compare(server.ContractHashes, client.ContractHashes);
        CollectionAssert.AreEqual(new[] { "extra.lobby", "inventory", "world" }, client.ContractHashes.Keys.ToArray());
        Assert.IsTrue(client.ContractHashes.Values.All(s => s.Length == 64 && s.All(char.IsAsciiHexDigitUpper)));
        Assert.AreSame(client.ContractHashes, client.ContractHashes);
        Assert.ThrowsException<NotSupportedException>(() =>
            ((IDictionary<string, string>)client.ContractHashes).Remove("world"));
    }

    [TestMethod]
    public void ListingIsStableAndKeepsEachNameOnOneLine()
    {
        var a = new ContractDescriptor("дверь\t1\r\nnext", Method("Ring"), Method("Answer"));
        var b = new ContractDescriptor("A", Method("Run"));
        var config = Build(a, b, a);
        var other = Build(b, new(a.Name, a.Methods.Reverse().ToArray()));
        Assert.AreEqual(config.FormatContracts(), other.FormatContracts());
        Assert.AreEqual($"A\t{config.ContractHashes[b.Name]}\nдверь\\t1\\r\\nnext\t{config.ContractHashes[a.Name]}",
            config.FormatContracts());
        Assert.AreEqual("", NetworkConfiguration.Empty.FormatContracts());
    }

    [TestMethod, Timeout(15000)]
    public async Task BothLogsAreLocalAndComparableAndWireCarriesNoList()
    {
        var (host, guest) = Versions();
        using var loop = new Loop();
        await using var server = new Server(loop.Service, host, Quiet);
        await using var client = new Client(loop.Service, guest, Quiet);
        var serverLog = new ConcurrentQueue<string>();
        var clientLog = new ConcurrentQueue<string>();
        server.Logger.OnMessage += (_, type, _, text) => { if (type == LogType.Warning) serverLog.Enqueue(text); };
        client.Logger.OnMessage += (_, type, _, text) => { if (type == LogType.Warning) clientLog.Enqueue(text); };
        var failed = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.AdmissionFailed += (_, error) => failed.TrySetResult(error);
        server.Start("host");
        var rejection = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(() => client.Connect("user"));
        Assert.AreEqual(HandshakeRejectReason.ContractMismatch, rejection.Reason);
        Assert.IsTrue(await failed.Task is EMIHandshakeException { Reason: HandshakeRejectReason.ContractMismatch });
        Assert.AreEqual(0, server.Clients.Count);

        static Dictionary<string, string> Read(ConcurrentQueue<string> log, NetworkConfiguration expected)
        {
            string entry = log.Single(line => line.Contains("code=ContractMismatch"));
            var lines = entry.Split('\n');
            StringAssert.Contains(lines[0], $"localHash={expected.Hash} contracts={expected.ContractHashes.Count}");
            Assert.AreEqual(expected.FormatContracts(), string.Join('\n', lines.Skip(1)));
            return lines.Skip(1).Select(line => line.Split('\t'))
                .ToDictionary(pair => pair[0], pair => pair[1], StringComparer.Ordinal);
        }
        Compare(Read(serverLog, host), Read(clientLog, guest));

        // Inspect every message sent in both directions. The original v4 Hello with
        // an empty game version has a 32-byte global digest and no variable tail.
        var wire = loop.Last.Sent.Concat(loop.Last.Peer.Sent).ToArray();
        byte[] hello = wire.Single(frame => frame[3] == 1);
        Assert.AreEqual(67, hello.Length);
        Assert.AreEqual(guest.Hash, Convert.ToHexString(hello.AsSpan(8, 32)));
        var reason = "RPC contract digest mismatch"u8;
        Assert.IsTrue(wire.Length >= 2);
        foreach (var frame in wire.Where(frame => frame != hello))
        {
            Assert.AreEqual(3, frame[3]);
            Assert.AreEqual((byte)HandshakeRejectReason.ContractMismatch, frame[4]);
            Assert.IsTrue(frame.AsSpan(9).SequenceEqual(reason));
        }
    }

    [TestMethod, Timeout(15000)]
    public async Task EmptyConfigurationAndFailingLogStillReportTheOriginalRejection()
    {
        using var loop = new Loop();
        await using var server = new Server(loop.Service, Config, Quiet);
        await using var client = new Client(loop.Service, NetworkConfiguration.Empty, Quiet);
        var failed = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.AdmissionFailed += (_, error) => failed.TrySetResult(error);
        var errors = new ConcurrentQueue<Exception>();
        client.LocalError += errors.Enqueue;
        var fault = new IOException("Log unavailable");
        var entries = new ConcurrentQueue<string>();
        client.Logger.OnMessage += (_, _, _, text) =>
        {
            if (!text.Contains("code=ContractMismatch")) return;
            entries.Enqueue(text);
            throw fault;
        };
        server.Start("host");
        var rejection = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(() => client.Connect("user"));
        Assert.AreEqual(HandshakeRejectReason.ContractMismatch, rejection.Reason);
        Assert.IsTrue(await failed.Task is EMIHandshakeException { Reason: HandshakeRejectReason.ContractMismatch });
        Assert.AreSame(fault, errors.Single());
        StringAssert.EndsWith(entries.Single(), $"localHash={NetworkConfiguration.Empty.Hash} contracts=0");
    }

    [TestMethod, Timeout(15000)]
    public async Task OtherRejectionsDoNotLogContractLists()
    {
        var options = Quiet with { VersionPolicy = GameVersionPolicy.Exact, GameVersion = "1" };
        await using var pair = new Pair(options, options with { GameVersion = "2" });
        var logs = new ConcurrentQueue<string>();
        pair.Server.Logger.OnMessage += (_, _, _, text) => logs.Enqueue(text);
        pair.Local.Logger.OnMessage += (_, _, _, text) => logs.Enqueue(text);
        var rejection = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(() => pair.Local.Connect("user"));
        Assert.AreEqual(HandshakeRejectReason.GameVersionRejected, rejection.Reason);
        await pair.Server.StopAsync();
        Assert.IsFalse(logs.Any(line => line.Contains("ContractMismatch") || line.Contains(Config.FormatContracts())));
    }
}
