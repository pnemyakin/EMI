using System.Collections.Concurrent;
using EMI.Network;

namespace EMI.Test;

[TestClass]
public sealed class Test_PacketBudget
{
    [TestMethod]
    public void ChargesActualStorageOnBothRentAndReuse()
    {
        var parent = new BufferBudget(1024);
        var child = new BufferBudget(1024, parent);
        foreach (int length in new[] { 0, 1, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 257 })
        {
            for (int i = 0; i < 2; i++)
            {
                var packet = child.RentPacket(length, 43);
                Assert.IsTrue(packet.Length >= length);
                Assert.AreEqual(packet.LongLength, child.Held);
                Assert.AreEqual(packet.LongLength, parent.Held);
                child.ReturnPacket(packet, 43);
                Assert.AreEqual(0L, child.Held);
                Assert.AreEqual(0L, parent.Held);
            }
        }
        Assert.ThrowsException<ArgumentOutOfRangeException>(() => child.RentPacket(-1, 43));
    }

    [TestMethod]
    public void RejectedReservationsReturnBothBudgets()
    {
        var parent = new BufferBudget(32);
        var child = new BufferBudget(512, parent);
        var small = new BufferBudget(31, parent);
        var held = child.RentPacket(17, 4);
        Assert.ThrowsException<BufferLimitException>(() => child.RentPacket(1, 4));
        Assert.AreEqual(32L, child.Held);
        Assert.AreEqual(32L, parent.Held);
        child.ReturnPacket(held, 4);
        Assert.ThrowsException<BufferLimitException>(() => small.RentPacket(17, 4));
        Assert.ThrowsException<BufferLimitException>(() => child.RentPacket(33, 4));
        Assert.ThrowsException<BufferLimitException>(() => child.RentPacket(257, 4));
        Assert.AreEqual(0L, parent.Held);
        Assert.AreEqual(0L, child.Held);
        Assert.AreEqual(0L, small.Held);
    }

    [TestMethod]
    public void ConcurrentReturnsAndBurstsHaveOneOwnerPerPacket()
    {
        var parent = new BufferBudget(1 << 20);
        var live = new ConcurrentDictionary<byte[], int>();
        var clients = Enumerable.Range(0, 4).Select(_ => new BufferBudget(1 << 17, parent)).ToArray();
        Parallel.For(0, clients.Length, id =>
        {
            var client = clients[id];
            var held = new byte[600][];
            for (int round = 0; round < 8; ++round)
            {
                long key = id * 8L; // same partition, more live packets than it can cache
                for (int i = 0; i < held.Length; ++i)
                {
                    held[i] = client.RentPacket(80, key);
                    if (!live.TryAdd(held[i], id)) throw new InvalidOperationException("Duplicate rent");
                    held[i][0] = (byte)id;
                }
                foreach (var packet in held)
                {
                    if (packet[0] != id || !live.TryRemove(packet, out int owner) || owner != id)
                        throw new InvalidOperationException("Invalid owner");
                    client.ReturnPacket(packet, key);
                }
            }
        });
        Assert.IsTrue(live.IsEmpty);
        Assert.IsTrue(clients.All(c => c.Held == 0));
        Assert.AreEqual(0L, parent.Held);
    }
}
