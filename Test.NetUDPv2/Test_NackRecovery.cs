using EMI.NetUDPv2;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.NetUDPv2;

[TestClass]
public class Test_NackRecovery
{
    [TestMethod]
    public void OldHoleBeyondAckBitmap_RemainsEligible()
    {
        var received = new HashSet<uint>(Enumerable.Range(11, 200).Select(i => (uint)i));
        var requests = new uint[V2Constants.MaxNackSequences];
        Assert.AreEqual(0, NetUDPv2Client.CollectNackSequences(10, null, received, requests));
        Assert.AreEqual(1, NetUDPv2Client.CollectNackSequences(10, 210, received, requests));
        Assert.AreEqual(10u, requests[0]);
        Assert.AreEqual(0, NetUDPv2Client.CollectNackSequences(211, 210, received, requests));
    }

    [TestMethod]
    public void OnlyPreviouslyObservableHolesAreRequested_AcrossSequenceWrap()
    {
        var received = new HashSet<uint> { uint.MaxValue, 1 };
        var requests = new uint[V2Constants.MaxNackSequences];
        int count = NetUDPv2Client.CollectNackSequences(uint.MaxValue - 1, 2, received, requests);
        CollectionAssert.AreEqual(new uint[] { uint.MaxValue - 1, 0 }, requests.Take(count).ToArray());
    }

    [TestMethod]
    public void SustainedLoss_BoundsOneNackBurst()
    {
        var requests = new uint[V2Constants.MaxNackSequences];
        int count = NetUDPv2Client.CollectNackSequences(0, 200, new HashSet<uint>(), requests);
        Assert.AreEqual(16, count);
        Assert.AreEqual(0u, requests[0]);
        Assert.AreEqual(15u, requests[count - 1]);
    }

    [TestMethod]
    public void NackRetry_WaitsForFeedbackAndExcludesAmbiguousRtt()
    {
        var packet = new PendingPacket(Array.Empty<byte>(), 0, 12, 10);
        Assert.AreEqual(40d, packet.RttSample(50));
        Assert.IsTrue(packet.TryRetransmitOnNack(100, 80));
        Assert.IsFalse(packet.TryRetransmitOnNack(150, 80));
        Assert.AreEqual(100L, packet.SentMs);
        Assert.AreEqual(-1d, packet.RttSample(160));
        Assert.IsTrue(packet.TryRetransmitOnNack(180, 80));
    }
}
