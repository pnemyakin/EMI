using EMI.NetUDP;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.NetUDP;

[TestClass]
public sealed class Test_AckHistory
{
    [TestMethod]
    public void ReferenceModelWithHolesAndWrap()
    {
        var history = new AckHistory();
        var reference = new HashSet<long>();
        var random = new Random(58);
        long max = uint.MaxValue - 4200L;
        var ranges = new SackRange[8193];
        for (int i = 0; i < 50_000; ++i)
        {
            long point = max + ((i % 31) switch
            {
                0 => 64, 1 => 65, 2 => -64, 3 => -65, 4 => -8192, 5 => -8193,
                6 => 0, 7 => -random.Next(15000), _ => 1
            });
            max = Math.Max(point, max);
            history.Record(unchecked((uint)point));
            reference.Add(point);
            if (i % 137 != 0) continue;
            reference.RemoveWhere(v => v < max - AckHistory.Window);
            Assert.AreEqual(unchecked((uint)max), history.Newest);
            var count = history.Snapshot(ranges, out ulong bits);
            var actual = new HashSet<long> { max };
            for (int j = 0; j < 64; ++j)
                if ((bits & (1UL << j)) != 0) actual.Add(max - 1 - j);
            for (int j = 0; j < count; ++j)
            {
                var range = ranges[j];
                long start = max + unchecked((int)(range.Start - (uint)max));
                long end = max + unchecked((int)(range.End - (uint)max));
                Assert.IsTrue(start <= end && end < max - 64 && start >= max - AckHistory.Window);
                for (long v = start; v <= end; ++v) actual.Add(v);
            }
            Assert.IsTrue(reference.SetEquals(actual), $"Mismatch at {i}");
        }
    }
}
