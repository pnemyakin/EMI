using EMI.NetUDP;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.NetUDP;

[TestClass]
public class Test_NackRecovery
{
    [TestMethod]
    public void OldHoleBeyondAckBitmap_RemainsEligible()
    {
        var received = new HashSet<uint>(Enumerable.Range(11, 200).Select(i => (uint)i));
        var requests = new uint[V2Constants.MaxNackSequences];
        Assert.AreEqual(0, NetUDPClient.CollectNackSequences(10, null, received, requests));
        Assert.AreEqual(1, NetUDPClient.CollectNackSequences(10, 210, received, requests));
        Assert.AreEqual(10u, requests[0]);
        Assert.AreEqual(0, NetUDPClient.CollectNackSequences(211, 210, received, requests));
    }

    [TestMethod]
    public void OnlyPreviouslyObservableHolesAreRequested_AcrossSequenceWrap()
    {
        var received = new HashSet<uint> { uint.MaxValue, 1 };
        var requests = new uint[V2Constants.MaxNackSequences];
        int count = NetUDPClient.CollectNackSequences(uint.MaxValue - 1, 2, received, requests);
        CollectionAssert.AreEqual(new uint[] { uint.MaxValue - 1, 0 }, requests.Take(count).ToArray());
    }

    [TestMethod]
    public void SustainedLoss_BoundsOneNackBurst()
    {
        var requests = new uint[V2Constants.MaxNackSequences];
        int count = NetUDPClient.CollectNackSequences(0, 200, new HashSet<uint>(), requests);
        Assert.AreEqual(16, count);
        Assert.AreEqual(0u, requests[0]);
        Assert.AreEqual(15u, requests[count - 1]);
    }

    [TestMethod]
    public void ReliableTrailerUsesOnlySpareCapacityBeforePublication()
    {
        const ulong token = 0x1122334455667788;
        using (var pending = new PendingPacket(new byte[32], 24, 1, 0))
        {
            Array.Fill(pending.Data, (byte)42);
            pending.PrepareTrailer(token);
            Assert.IsTrue(pending.HasTrailer);
            Assert.AreEqual(24, pending.Length);
            Assert.IsTrue(pending.Data.Take(24).All(b => b == 42));
            Assert.AreEqual(token, V2Headers.ReadUInt64(pending.Data, pending.Length));
        }

        // Seven spare bytes cannot hold the token.
        using var smaller = new PendingPacket(new byte[32], 25, 2, 1);
        Array.Fill(smaller.Data, (byte)17);
        Assert.IsFalse(smaller.HasTrailer);
        smaller.PrepareTrailer(token);
        Assert.IsFalse(smaller.HasTrailer);
        Assert.AreEqual(25, smaller.Length);
        Assert.IsTrue(smaller.Data.All(b => b == 17));
    }

    [TestMethod]
    public void RetryPreventsRecycleAndTheNextLeaseHasFreshTiming()
    {
        var pool = new PendingPacket.Pool();
        var first = pool.Rent(7, null, uint.MaxValue, 10);
        first.Data[0] = 37;
        first.PrepareTrailer(42);
        Assert.IsTrue(first.HasTrailer);
        var ackMap = first.Retain();
        var retry = first.Retain();
        Assert.IsTrue(first.TryRetransmitOnNack(50, 20));
        first.Attempts = 2;
        first.Dispose();
        ackMap.Dispose();

        using var concurrent = pool.Rent(7, null, 0, 60);
        Assert.AreNotSame(retry, concurrent);
        Assert.AreEqual((byte)37, retry.Data[0]);
        Assert.AreEqual(-1d, retry.RttSample(80));
        retry.Dispose();
        Assert.IsNull(first.Data);

        using var next = pool.Rent(6, null, 1, 100);
        Assert.AreSame(first, next);
        Assert.IsFalse(next.HasTrailer);
        Assert.AreEqual(0, next.Attempts);
        Assert.AreEqual(1u, next.Sequence);
        Assert.AreEqual(6, next.Length);
        Assert.AreEqual(100L, next.FirstSentMs);
        Assert.AreEqual(100L, next.SentMs);
        Assert.AreEqual(1d, next.RttSample(101));
        Assert.IsTrue(next.TryRetransmitOnNack(102, 80));
    }

    [TestMethod, Timeout(15000)]
    public void ConcurrentAckAndRetriesReleaseOneRecordAndOneArray()
    {
        var pool = new PendingPacket.Pool();
        for (uint seq = 0; seq < 64; ++seq)
        {
            var owner = pool.Rent(23, null, seq, 5);
            owner.Data[0] = (byte)seq;
            owner.PrepareTrailer(seq + 1000UL);
            var map = owner.Retain();
            var readers = Enumerable.Range(0, 16).Select(_ => owner.Retain()).ToArray();
            Parallel.Invoke(owner.Dispose, map.Dispose, () => Parallel.ForEach(readers, retry =>
            {
                using (retry)
                {
                    Assert.AreEqual(seq, retry.Sequence);
                    Assert.AreEqual((byte)seq, retry.Data[0]);
                    Assert.AreEqual(seq + 1000UL, V2Headers.ReadUInt64(retry.Data, retry.Length));
                }
            }));
            using var a = pool.Rent(23, null, seq, 10);
            using var b = pool.Rent(23, null, seq, 20);
            Assert.AreSame(owner, a);
            Assert.AreNotSame(a, b);
            Assert.AreNotSame(a.Data, b.Data);
        }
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
