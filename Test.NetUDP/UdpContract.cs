using EMI;
using EMI.Generated;

namespace Test.NetUDP;

[RpcContract]
public interface IUdpTest
{
    Task<string> Echo(string value);
    [Fast, OneWay] Task Snapshot(byte[] value);
    [OneWay] Task Reliable(byte[] value);
    [Fast, OneWay] Task Move(int value);
    [OneWay] Task ReliableMove(int value);
}

internal sealed class UdpReceiver(Action<int>? observe = null) : IUdpTest
{
    internal static readonly NetworkConfiguration Configuration =
        new NetworkConfigurationBuilder().AddModule(Test_NetUDPContracts.Instance).Build();
    public Task<string> Echo(string value) => Task.FromResult(value);
    public Task Snapshot(byte[] value) { observe?.Invoke(value.Length); return Task.CompletedTask; }
    public Task Reliable(byte[] value) => Snapshot(value);
    public Task Move(int value) { observe?.Invoke(value); return Task.CompletedTask; }
    public Task ReliableMove(int value) => Move(value);
}
