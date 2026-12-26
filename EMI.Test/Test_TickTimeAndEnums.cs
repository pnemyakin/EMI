namespace EMI.Test
{
    [TestClass]
    public class Test_TickTime
    {
        [TestMethod("TickTime.Now возвращает ненулевое значение")]
        public void Now_ReturnsNonDefault()
        {
            var now = TickTime.Now;
            Assert.AreNotEqual(default(DateTime), now);
        }

        [TestMethod("TickTime.Now монотонно растёт")]
        public void Now_IsMonotonicallyIncreasing()
        {
            var t1 = TickTime.Now;
            // Спин немного чтобы гарантировать разницу
            for (int i = 0; i < 1000; i++) { }
            var t2 = TickTime.Now;
            Assert.IsTrue(t2 >= t1, $"t2 ({t2.Ticks}) должно быть >= t1 ({t1.Ticks})");
        }

        [TestMethod("Два вызова TickTime.Now дают близкие значения")]
        public void Now_ConsecutiveCalls_CloseValues()
        {
            var t1 = TickTime.Now;
            var t2 = TickTime.Now;
            var diff = t2 - t1;

            // Разница между двумя последовательными вызовами должна быть < 1 секунды
            Assert.IsTrue(diff.TotalSeconds < 1.0, $"Разница {diff.TotalSeconds}s слишком велика");
        }
    }

    [TestClass]
    public class Test_FrameKinds
    {
        [TestMethod]
        public void FramesAndFlagsAreDistinct()
        {
            var values = Enum.GetValues<FrameKind>();
            Assert.AreEqual(values.Length, values.Distinct().Count());
            Assert.AreEqual(0, (int)(FrameKind.Address & FrameKind.Forwarded));
            Assert.IsFalse(values.Contains(FrameKind.Call | FrameKind.Address));
            Assert.IsFalse(values.Contains(FrameKind.Call | FrameKind.Forwarded));
        }
    }
}
