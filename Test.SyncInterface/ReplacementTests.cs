using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using EMI;
using EMI.NetStream;
using EMI.NetTCP;
using EMI.NetUDP;
using EMI.Network;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using static Test.SyncInterface.SessionTests;

namespace Test.SyncInterface;

[TestClass, DoNotParallelize]
public sealed class ReplacementTests
{
    private sealed class Bell(int value) : IDoorBell
    {
        public Task Ring() => Task.CompletedTask;
        public Task<int> Read() => Task.FromResult(value);
        public void Chime() { }
    }

    [TestMethod, Timeout(15000)]
    public async Task RunningCallKeepsInvokerAndHandlerWhileQueuedCallsFollowReplacement()
    {
        await using var p = new Pair();
        await p.Open();
        var pump = new PumpDispatcher();
        using var binding = IDoorBellRpc.Bind(p.Peer, new Bell(0), 42, new() { Dispatcher = pump });
        var address = binding.Address;
        var proxy = IDoorBellRpc.Remote(p.Local, address);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // A manual invoker may access Handler for the first time after an await.
        var methods = IDoorBellRpc.Description().Methods.OrderByDescending(m => m.Signature == "Read()").ToArray();
        var descriptor = new ContractDescriptor(binding.Contract, methods);
        var invokers = methods.Select(method => new RpcInvoker(async call =>
        {
            call.Decoded(true);
            Assert.AreEqual("Read()", method.Signature);
            await release.Task;
            BinaryPrimitives.WriteInt32LittleEndian(call.Reply(sizeof(int)), (int)call.Handler);
        })).ToArray();
        binding.Replace(new RpcImplementation(descriptor, 11, invokers, _ => true));

        var started = proxy.Read();
        await Until(() => pump.PendingCount == 1);
        pump.Pump();
        try
        {
            Assert.AreEqual(1, p.Peer.Load.Running);
            var queued = proxy.Read();
            await Until(() => pump.PendingCount == 1);

            binding.Replace(new Bell(22));
            Assert.AreEqual(address, binding.Address);
            var after = proxy.Read();
            await Until(() => pump.PendingCount == 2);
            pump.Pump();
            Assert.AreEqual(22, await queued);
            Assert.AreEqual(22, await after);
            Assert.IsFalse(started.IsCompleted);
        }
        finally { release.SetResult(); }
        Assert.AreEqual(11, await started);
    }

    [TestMethod, Timeout(15000)]
    public async Task NamedContractPreservesOrderedAndLatestQueues()
    {
        await using var p = new Pair();
        await p.Open();
        var pump = new PumpDispatcher();
        var first = new Movement();
        var next = new Movement();
        using var binding = IMovementRpc.Bind(p.Peer, first, options: new() { Dispatcher = pump }, name: "spectator");
        var proxy = IMovementRpc.Remote(p.Local, name: "spectator");
        var a = proxy.Shot(1);
        var b = proxy.Shot(2);
        proxy.Final(3);
        await Until(() => p.Peer.Load.Queued == 3);

        binding.Replace(next);
        await Until(() => { pump.Pump(); return a.IsCompleted && b.IsCompleted && next.Calls.Count == 3; });
        await Task.WhenAll(a, b);
        Assert.IsTrue(first.Calls.IsEmpty);
        Assert.IsTrue(next.Calls.Contains(3));
        CollectionAssert.AreEqual(new[] { 1, 2 }, next.Calls.Where(value => value != 3).ToArray());
    }

    [TestMethod, Timeout(15000)]
    public async Task FailedReplaceLeavesOldHandlerAndRevocationStillInvalidatesDefaultProxy()
    {
        await using var p = new Pair();
        await p.Open();
        int value = 0;
        using var binding = IAdminRpc.Bind(p.Peer, () => { value = 1; return Task.CompletedTask; });
        var proxy = IAdminRpc.Remote(p.Local);
        var descriptor = IAdminRpc.Description();
        RpcImplementation Other(ContractDescriptor contract, bool compatible = true) =>
            new(contract, new object(), [_ => ValueTask.CompletedTask], _ => compatible);
        var changed = new ContractDescriptor(descriptor.Name, descriptor.Methods.Single() with { Urgent = true });
        Assert.ThrowsException<InvalidOperationException>(() => binding.Replace(Other(changed)));
        Assert.ThrowsException<InvalidOperationException>(() => binding.Replace(Other(descriptor, false)));
        Assert.ThrowsException<InvalidOperationException>(() => binding.Replace(Other(new("other", descriptor.Methods.Single()))));
        await proxy.Open();
        Assert.AreEqual(1, value);

        IAdminRpc.Replace(binding, () => { value = 2; return Task.CompletedTask; });
        await proxy.Open();
        Assert.AreEqual(2, value);
        binding.Dispose();
        Assert.ThrowsException<ObjectDisposedException>(() => binding.Replace(Other(descriptor)));
        using var next = IAdminRpc.Bind(p.Peer, () => Task.CompletedTask);
        Assert.AreNotEqual(binding.Address, next.Address);
        await Rejected(proxy.Open(), RpcError.HandlerNotRegistered);
        await IAdminRpc.Remote(p.Local, next.Address).Open();

        using var route = p.Peer.Forward(descriptor, (_, _, _) => [], 5);
        Assert.ThrowsException<InvalidOperationException>(() => route.Replace(Other(descriptor)));
    }

    // Only the implementation is loaded twice. EMI.NetStream (the contract) stays in the host.
    public sealed class FileSource(TaskCompletionSource started, Task<long> result) : IFileSource
    {
        public async Task<long> OpenFile(string name)
        {
            started.TrySetResult();
            return await result + name.Length;
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static RpcBinding Load(AssemblyLoadContext plugin, Client peer, TaskCompletionSource started, Task<long> result)
    {
        var assembly = plugin.LoadFromAssemblyPath(typeof(FileSource).Assembly.Location);
        var type = assembly.GetType(typeof(FileSource).FullName!, throwOnError: true)!;
        var handler = (IFileSource)Activator.CreateInstance(type, started, result)!;
        return IFileSourceRpc.Bind(peer, handler);
    }

    [DataTestMethod, Timeout(20000)]
    [DataRow(false)]
    [DataRow(true)]
    public async Task CollectibleHandlerUnloadsWhileDefaultProxyAndConnectionStayLive(bool udp)
    {
        INetworkService transport = udp ? NetUDPService.Service : NetTCPService.Service;
        var config = new NetworkConfigurationBuilder().AddModule(StreamContracts.Instance).Build();
        await using var server = new Server(transport, config, Quiet);
        const string address = "127.0.0.1#42371";
        server.Start(address);
        await using var client = new Client(transport, config, Quiet);
        Assert.IsTrue(await client.Connect(address));
        var peer = await server.Accept();
        var proxy = IFileSourceRpc.Remote(client);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var result = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var plugin = new AssemblyLoadContext("old-handler", isCollectible: true);
        var weak = new WeakReference(plugin, trackResurrection: true);
        using var binding = Load(plugin, peer, started, result.Task);
        var old = proxy.OpenFile("old");
        await started.Task;
        try
        {
            binding.Replace(new FileSource(started, Task.FromResult(20L)));
            plugin.Unload();
            plugin = null;
            Assert.AreEqual(23L, await proxy.OpenFile("new"));
        }
        finally { result.SetResult(10L); }
        Assert.AreEqual(13L, await old);
        await Until(() => peer.Load.Running == 0);
        for (int i = 0; i < 10 && weak.IsAlive; ++i)
        {
            await Task.Delay(10);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }
        Assert.IsFalse(weak.IsAlive, "The old handler assembly is still rooted.");
        Assert.IsTrue(binding.Active);
        Assert.AreEqual(25L, await proxy.OpenFile("again"));
    }
}
