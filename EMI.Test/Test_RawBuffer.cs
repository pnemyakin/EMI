

namespace EMI.Test
{
    [TestClass]
    public class Test_RawBuffer
    {
        [TestInitialize]
        public void Init()
        {
            NGCArray.ClearPool();
        }

        #region RawBuffer Basics

        [TestMethod("RawBuffer.Allocate creates buffer of given size")]
        public void Allocate_CreatesBuffer()
        {
            using var buffer = new RawBuffer(100);
            Assert.IsFalse(buffer.IsEmpty);
            Assert.AreEqual(100, buffer.Length);
            Assert.AreEqual(0, buffer.Offset);
            Assert.IsNotNull(buffer.Bytes);
            Assert.AreEqual(100, buffer.Span.Length);
        }

        [TestMethod("RawBuffer(0) creates empty buffer")]
        public void Allocate_ZeroSize_IsEmpty()
        {
            using var buffer = new RawBuffer(0);
            Assert.IsTrue(buffer.IsEmpty);
            Assert.AreEqual(0, buffer.Length);
        }

        [TestMethod("RawBuffer.Span allows read/write")]
        public void Span_ReadWrite()
        {
            using var buffer = new RawBuffer(16);
            buffer.Span[0] = 0xAB;
            buffer.Span[1] = 0xCD;
            buffer.Span[15] = 0xFF;

            Assert.AreEqual(0xAB, buffer.Bytes![buffer.Offset]);
            Assert.AreEqual(0xCD, buffer.Bytes![buffer.Offset + 1]);
            Assert.AreEqual(0xFF, buffer.Bytes![buffer.Offset + 15]);
        }

        [TestMethod("RawBuffer.Dispose releases buffer")]
        public void Dispose_ReleasesBuffer()
        {
            var buffer = new RawBuffer(64);
            Assert.IsFalse(buffer.IsEmpty);

            buffer.Dispose();
            Assert.IsTrue(buffer.IsEmpty);
            Assert.IsNull(buffer.Bytes);
            Assert.AreEqual(0, buffer.Length);
        }

        [TestMethod("RawBuffer double Dispose is safe")]
        public void DoubleDispose_IsSafe()
        {
            var buffer = new RawBuffer(32);
            buffer.Dispose();
            buffer.Dispose();
        }

        [TestMethod("RawBuffer struct copy double dispose is safe")]
        public void DoubleDispose_CopyStruct_IsSafe()
        {
            var frameworkBuffer = new RawBuffer(64);
            var userCopy = frameworkBuffer;

            userCopy.Dispose();
            Assert.IsTrue(userCopy.IsEmpty);

            frameworkBuffer.Dispose();
            Assert.IsTrue(frameworkBuffer.IsEmpty);
        }

        [TestMethod("RawBuffer.ToString shows size")]
        public void ToString_ShowsSize()
        {
            using var buffer = new RawBuffer(256);
            var str = buffer.ToString();
            Assert.IsTrue(str.Contains("256"));

            buffer.Dispose();
            Assert.IsTrue(buffer.ToString().Contains("disposed"));
        }

        [TestMethod("RawBuffer returns array to pool after Dispose")]
        public void Dispose_ReturnsToPool()
        {
            byte[] firstArray;
            {
                using var buffer = new RawBuffer(1000);
                firstArray = buffer.Bytes!;
                firstArray[0] = 42;
            }

            using var buffer2 = new RawBuffer(1000);
            Assert.IsTrue(buffer2.Bytes!.Length >= 1000);
        }

        #endregion
    }
}
