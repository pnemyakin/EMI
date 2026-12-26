using System.Globalization;
using EMI;
using EMI.Generated;
using EMI.Handshake;
using EMI.MyException;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.SyncInterface;

[TestClass]
public sealed class ConfigurationTests
{
    private static MethodDescriptor Method(string id, string schema = "int:4") =>
        new(id, schema, null, RpcCompletion.Notification);

    [DataTestMethod]
    [DataRow(254, 1)]
    [DataRow(255, 1)]
    [DataRow(256, 2)]
    [DataRow(65534, 2)]
    [DataRow(65535, 2)]
    [DataRow(65536, 4)]
    public async Task IndexWidthInPacketAndConfigurationLifetime(int count, int width)
    {
        var real = IMovementRpc.Description();
        var filler = new ContractModule(new ContractDescriptor("a.filler", Enumerable.Range(1, count - real.Methods.Count)
            .Select(i => Method(i.ToString("D6", CultureInfo.InvariantCulture))).ToArray()));
        var module = new ContractModule(real);
        var builder = new NetworkConfigurationBuilder().AddModule(module).AddModule(filler).AddModule(module);
        var first = builder.Build();
        var culture = CultureInfo.CurrentCulture;
        NetworkConfiguration second;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("tr-TR");
            second = new NetworkConfigurationBuilder().AddModule(filler).AddModule(module).Build();
        }
        finally { CultureInfo.CurrentCulture = culture; }
        Assert.AreEqual(first.Hash, second.Hash);
        Assert.AreEqual(count, first.MethodCount);
        Assert.AreEqual(width, first.IndexWidth);
        foreach (int i in new[] { 1, count })
        {
            var data = new byte[width];
            first.WriteIndex(data, i);
            Assert.AreEqual(i, second.ReadIndex(data));
        }
        Assert.ThrowsException<InvalidDataException>(() => first.ReadIndex(new byte[width]));
        Assert.ThrowsException<InvalidOperationException>(() => builder.AddModule(filler));
        using var loop = new Loop();
        await using var server = new Server(loop.Service, first, SessionTests.Quiet);
        server.Start("host");
        await using var client = new Client(loop.Service, second, SessionTests.Quiet);
        await client.Connect("user");
        var peer = await server.Accept();
        var handler = IMovementRpc.Bind(peer, new Movement());
        var proxy = IMovementRpc.Remote(client);
        loop.Last.Sent.Clear();
        Assert.AreEqual(12, await proxy.Health(7));
        handler.Dispose();
        await SessionTests.Rejected(proxy.Health(7), RpcError.HandlerNotRegistered);
        Assert.AreEqual(2, loop.Last.Sent.Count);
        foreach (var packet in loop.Last.Sent)
        {
            Assert.AreEqual(1 + width + 8 + 4, packet.Length);
            Assert.AreEqual("Health(int)", first[first.ReadIndex(packet.AsSpan(1))].Method.Signature);
        }
        Assert.AreEqual(first.Hash, client.Configuration.Hash);
    }

    [TestMethod]
    public void ConflictAndDependencyNeverProducePartialTables()
    {
        var a = new ContractModule(new ContractDescriptor("a", Method("test")));
        var b = new ContractModule(new ContractDescriptor("a", Method("test", "custom:v2")));
        var builder = new NetworkConfigurationBuilder().AddModule(a).AddModule(b);
        Assert.ThrowsException<InvalidOperationException>(() => builder.Build());
        Assert.ThrowsException<InvalidOperationException>(() => builder.Build());
        var dependent = new ContractModule(new ContractDescriptor("dependent", Method("op"))) { Dependencies = ["a"] };
        builder = new NetworkConfigurationBuilder().AddModule(dependent);
        Assert.ThrowsException<InvalidOperationException>(() => builder.Build());
        Assert.AreEqual(2, builder.AddModule(a).Build().MethodCount);
    }

    [TestMethod]
    public async Task VersionAndCapabilitiesAreIndependentFromSchemas()
    {
        foreach (var (a, b, expected) in new[]
        {
            (SessionTests.Quiet with { GameVersion = "1", VersionPolicy = GameVersionPolicy.Exact },
                SessionTests.Quiet with { GameVersion = "2" }, HandshakeRejectReason.GameVersionRejected),
            (SessionTests.Quiet with { RequireCompression = true }, SessionTests.Quiet,
                HandshakeRejectReason.RequiredCapabilityMissing),
            (SessionTests.Quiet, SessionTests.Quiet with { Capabilities = EMICapabilities.None },
                HandshakeRejectReason.RequiredCapabilityMissing),
            (SessionTests.Quiet, SessionTests.Quiet with { SupportedPing = PingModes.Basic },
                HandshakeRejectReason.PingUnsupported)
        })
        {
            await using var pair = new SessionTests.Pair(a, b);
            var rejection = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(() => pair.Local.Connect("test"));
            Assert.AreEqual(expected, rejection.Reason);
        }
    }
}
