using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[RpcContract("test.chat")]
public interface IChat
{
    [ToServer] void Say(string body);
}

[RpcContract("test.answer")]
public interface IAnswer
{
    [ToClient] Task<int> Add(Client caller, int amount = 5, CancellationToken ct = default);
}

[RpcContract("test.inventory")]
public interface IInventory
{
    [Ordered] void Give(int id, int count = 1);
    [Ordered] void Notify(params int[] ids);
    [Ordered] void Say(string body);
    [Ordered] Task<int> Load(int zone, CancellationToken ct = default);
    Task<int> Sum(params int[] numbers);
    Task<string> Echo(string body, int block = 42);
}

[TestClass]
public sealed class DeveloperApiTests
{
    [TestMethod, Timeout(15000)]
    public async Task SingleMethodSharesAndBindsWithoutAdditionalContracts()
    {
        using var wire = new Loop();
        var config = NetworkConfiguration.Create(IChatRpc.Module, IAnswerRpc.Module);
        Assert.AreEqual(2, config.MethodCount);
        await using var server = new Server(wire.Service, config, Quiet);
        var text = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var chat = IChatRpc.Share(server, body => text.TrySetResult(body));
        server.Start("test");
        await using var local = new Client(wire.Service, config, Quiet);
        using var answer = IAnswerRpc.Bind(local, async (caller, amount, ct) =>
        {
            await Task.Yield();
            Assert.AreSame(local, caller);
            ct.ThrowIfCancellationRequested();
            return amount + 1;
        });
        Assert.IsTrue(await local.Connect("alice"));
        var peer = await server.Accept();
        IChat remote = IChatRpc.Remote(local);
        remote.Say(body: "hello");
        Assert.AreEqual("hello", await text.Task);
        Assert.AreEqual(6, await IAnswerRpc.Remote(peer).Add(ct: default));
        Assert.ThrowsException<InvalidOperationException>(() => IChatRpc.Remote(peer).Say("wrong direction"));
        Assert.ThrowsException<InvalidOperationException>(() => IAnswerRpc.Remote(local).Add());
        answer.Dispose();
        await Rejected(IAnswerRpc.Remote(peer).Add(), RpcError.HandlerNotRegistered);
    }

    private sealed class Inventory : IInventory
    {
        public int Value;
        public void Give(int id, int count) => Value += id * count;
        public void Notify(params int[] ids) => Value += ids.Sum();
        public void Say(string body) => Value += body.Length;
        public Task<int> Load(int zone, CancellationToken ct) => Task.FromResult(Value + zone);
        public Task<int> Sum(params int[] numbers) => Task.FromResult(numbers.Sum());
        public Task<string> Echo(string body, int block) => Task.FromResult(body + block);
    }

    [TestMethod, Timeout(15000)]
    public async Task NamedOptionalVariadicAndInterfaceCallsUseTheSameProxy()
    {
        await using var pair = new Pair();
        await pair.Open();
        using var binding = IInventoryRpc.Bind(pair.Peer, new Inventory());
        var proxy = IInventoryRpc.Remote(pair.Local);
        IInventory service = proxy;
        proxy.Give(9);
        proxy.Notify(4, 8);
        proxy.Say(body: "ok");
        Assert.AreEqual(30, await proxy.Load(7, ct: default));
        Assert.AreEqual(3, await proxy.Sum(1, 2));
        Assert.AreEqual(7, await proxy.Sum([3, 4], cancellationToken: default));
        Assert.AreEqual(11, await service.Sum(5, 6));
        Assert.AreEqual("test42", await service.Echo(body: "test"));
        Assert.AreEqual("code42", await proxy.Echo(body: "code"));
        var group = IInventoryRpc.Broadcast([pair.Local]);
        group.Give(5);
        Assert.AreEqual(28, await service.Load(0));
    }
}
