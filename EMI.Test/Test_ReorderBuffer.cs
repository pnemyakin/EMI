using System;
using System.Collections.Generic;
using EMI.NGC;
using EMI.Ordering;

namespace EMI.Test
{
    [TestClass]
    public class Test_ReorderBuffer
    {
        // Хелпер: создаёт Handle из простого буфера (владение освобождается через Dispose).
        private static InputStackBuffer.Handle H(int marker)
        {
            // marker кладём в первый байт, чтобы отличать пакеты в порядке релиза.
            var buf = new EasyArray(new byte[] { (byte)marker });
            // Handle с null-буфером-хранилищем: Dispose просто освободит массив.
            return new InputStackBuffer.Handle(null, buf);
        }

        private static ReorderBuffer Make(out List<int> released, out List<string> disconnects)
        {
            var rel = new List<int>();
            var dis = new List<string>();
            released = rel;
            disconnects = dis;
            return new ReorderBuffer(
                channel: 0,
                release: h => { rel.Add(h.Buffer.Bytes[h.Buffer.Offset]); h.Dispose(); },
                disconnect: reason => dis.Add(reason));
        }

        [TestMethod("Reorder: пакеты по порядку отдаются сразу")]
        public void InOrder_ReleasedImmediately()
        {
            var rb = Make(out var released, out _);
            rb.Accept(0, H(0));
            rb.Accept(1, H(1));
            rb.Accept(2, H(2));
            CollectionAssert.AreEqual(new[] { 0, 1, 2 }, released);
        }

        [TestMethod("Reorder: пришедшее вперёд придерживается до заполнения пропуска")]
        public void OutOfOrder_BufferedUntilGapFilled()
        {
            var rb = Make(out var released, out _);
            rb.Accept(0, H(0));
            rb.Accept(2, H(2)); // вперёд — придержать
            CollectionAssert.AreEqual(new[] { 0 }, released, "2 должен ждать 1");
            rb.Accept(1, H(1)); // закрывает пропуск → отдать 1 и 2
            CollectionAssert.AreEqual(new[] { 0, 1, 2 }, released);
        }

        [TestMethod("Reorder: несколько придержанных отдаются непрерывной цепочкой")]
        public void OutOfOrder_ContiguousChainReleased()
        {
            var rb = Make(out var released, out _);
            rb.Accept(0, H(0));
            rb.Accept(3, H(3));
            rb.Accept(2, H(2));
            rb.Accept(1, H(1)); // 1 закрывает пропуск → 1,2,3 разом
            CollectionAssert.AreEqual(new[] { 0, 1, 2, 3 }, released);
        }

        [TestMethod("Reorder: дубликат уже отданного seq отбрасывается")]
        public void Duplicate_Dropped()
        {
            var rb = Make(out var released, out _);
            rb.Accept(0, H(0));
            rb.Accept(1, H(1));
            rb.Accept(0, H(0)); // старьё
            rb.Accept(1, H(1)); // дубль
            CollectionAssert.AreEqual(new[] { 0, 1 }, released);
        }

        [TestMethod("Reorder: канал стартует с seq=0; старшие seq придерживаются до прихода 0")]
        public void ChannelStartsAtZero()
        {
            var rb = Make(out var released, out _);
            // Канал всегда ожидает seq=0 первым (протокольный инвариант отправителя).
            rb.Accept(2, H(2)); // вперёд — придержать
            rb.Accept(1, H(1)); // вперёд — придержать
            Assert.AreEqual(0, released.Count, "пока нет seq=0 — ничего не отдаём");
            rb.Accept(0, H(0)); // закрывает начало → отдать 0,1,2
            CollectionAssert.AreEqual(new[] { 0, 1, 2 }, released);
        }

        [TestMethod("Reorder: выход за окно → disconnect с причиной")]
        public void WindowExceeded_Disconnects()
        {
            var rb = Make(out var released, out var disconnects);
            rb.Accept(0, H(0)); // expected=0, отдан; expected=1
            rb.Accept((short)(ReorderBuffer.WindowLimit + 1), H(1)); // gap >= WindowLimit
            Assert.AreEqual(1, disconnects.Count, "должен быть ровно один disconnect");
            StringAssert.Contains(disconnects[0], "window exceeded");
        }

        [TestMethod("Reorder: после разрыва новые пакеты молча отбрасываются")]
        public void AfterBroken_PacketsDropped()
        {
            var rb = Make(out var released, out var disconnects);
            rb.Accept(0, H(0));
            rb.Accept((short)(ReorderBuffer.WindowLimit + 1), H(99)); // ломает
            int relCountAfterBreak = released.Count;
            rb.Accept(1, H(1)); // после поломки — дроп
            Assert.AreEqual(relCountAfterBreak, released.Count, "после разрыва релизов быть не должно");
        }

        [TestMethod("Reorder: seq заворачивается через границу short без ложного дропа")]
        public void SeqWrap_HandledByRfc1982()
        {
            var rb = Make(out var released, out var disconnects);
            // Канал стартует с 0. Прогоняем по порядку до самой границы short и за неё:
            // ... 32766, 32767, -32768 (wrap), -32767 — переход через границу не должен рвать порядок.
            int total = 0;
            for (int seq = 0; seq <= short.MaxValue; seq++) // 0..32767
            {
                rb.Accept((short)seq, H(seq & 0xFF));
                total++;
            }
            // Пересекаем границу: следующий seq = (short)32768 = -32768, затем -32767 ...
            for (int k = 0; k < 4; k++)
            {
                short seq = (short)(short.MaxValue + 1 + k); // -32768, -32767, -32766, -32765
                rb.Accept(seq, H(0));
                total++;
            }
            Assert.AreEqual(total, released.Count, "wrap через границу short не должен терять пакеты");
            Assert.AreEqual(0, disconnects.Count, "корректная последовательность не должна рвать соединение");
        }

        [TestMethod("Reorder: Clear освобождает придержанные без релиза")]
        public void Clear_DropsPending()
        {
            var rb = Make(out var released, out _);
            rb.Accept(0, H(0));
            rb.Accept(2, H(2)); // придержан
            rb.Clear();
            rb.Accept(1, H(1)); // после Clear канал broken → дроп
            CollectionAssert.AreEqual(new[] { 0 }, released);
        }
    }
}
