using EMI;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.SyncInterface;

[RpcContract] public interface IAxisOriginal { void Move(float x, float y); }
[RpcContract] public interface IAxisSwapped { void Move(float y, float x); }
[RpcContract] public interface IAxisAliased
{
    void Move(Client session, [RpcArgument("x")] float horizontal, [RpcArgument("y")] float vertical);
}

[TestClass]
public sealed class SemanticTests
{
    [TestMethod]
    public void ReorderingEqualTypesChangesOnlyTheSemanticContract()
    {
        static NetworkConfiguration Configure(ContractDescriptor descriptor) =>
            new NetworkConfigurationBuilder().AddModule(new ContractModule(
                new ContractDescriptor("movement", descriptor.Methods.ToArray()))).Build();
        var original = IAxisOriginalRpc.Description();
        var swapped = IAxisSwappedRpc.Description();
        Assert.AreEqual(original.Methods[0].Signature, swapped.Methods[0].Signature);
        Assert.AreEqual(8, swapped.Methods[0].FixedSize);
        var a = Configure(original);
        var b = Configure(swapped);
        var c = Configure(IAxisAliasedRpc.Description());
        Assert.AreNotEqual(a.Hash, b.Hash);
        Assert.AreNotEqual(a.ContractHashes["movement"], b.ContractHashes["movement"]);
        Assert.AreEqual(a.Hash, c.Hash);
        Assert.AreEqual(a.ContractHashes["movement"], c.ContractHashes["movement"]);
    }
}
