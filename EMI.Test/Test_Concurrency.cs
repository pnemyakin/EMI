namespace EMI.Test
{
    using EMI.NGC;


    /// <summary>
    /// Тесты конкурентности — гарантируют корректность при параллельном доступе.
    /// Если заменить spin-wait на Channel или Dictionary на ConcurrentDictionary,
    /// эти тесты должны продолжать проходить.
    /// </summary>
    [TestClass]
    public class Test_Concurrency
    {
        [TestMethod, Timeout(15000)]
        public async Task FastAdmissionTracksBothLimitsAndReopensAfterRelease()
        {
            var budget = new LoadBudget(new RpcLimits { SendQueue = 2, SendBytes = 12 });
            for (int i = 0; i < 32; ++i)
            {
                Assert.IsTrue(budget.HasSendCapacity);
                Assert.IsTrue(budget.TrySend(12, false, out _));
                Assert.IsFalse(budget.HasSendCapacity);
                Assert.IsFalse(budget.TrySend(1, true, out var waiting));
                await Task.Run(() => budget.Sent(12));
                await waiting!.WaitAsync(TimeSpan.FromSeconds(2));
                Assert.IsTrue(budget.HasSendCapacity);

                Assert.IsTrue(budget.TrySend(8, false, out _));
                Assert.IsFalse(budget.TrySend(5, false, out _));
                Assert.IsTrue(budget.HasSendCapacity);
                int accepted = 0;
                Parallel.For(0, 64, _index =>
                {
                    if (budget.HasSendCapacity && budget.TrySend(1, false, out _))
                        Interlocked.Increment(ref accepted);
                });
                Assert.AreEqual(1, accepted);
                Assert.IsFalse(budget.HasSendCapacity);
                Assert.IsFalse(budget.TrySend(1, false, out _));
                budget.Sent(8);
                Assert.IsTrue(budget.HasSendCapacity);
                Assert.IsTrue(budget.TrySend(11, false, out _));
                Assert.IsFalse(budget.HasSendCapacity);
                budget.Sent(11);
                budget.Sent(1);
            }
            Assert.IsTrue(budget.HasSendCapacity);
            Assert.AreEqual(0, budget.Snapshot().Sending);
            Assert.AreEqual(0L, budget.Snapshot().Outgoing);
        }

        [TestMethod, Timeout(15000)]
        public void InputTracksHoldsIndependentlyAtAndBeyondFourGiB()
        {
            foreach (long limit in new[] { (long)uint.MaxValue, 1L << 32, long.MaxValue })
            {
                var budget = new LoadBudget(new RpcLimits { QueuedCalls = 2, QueuedBytes = limit });
                Assert.ThrowsException<ArgumentOutOfRangeException>(() => budget.TryQueue(-1));
                Assert.IsTrue(budget.TryQueue(int.MaxValue));
                Assert.IsTrue(budget.TryQueue(int.MaxValue));
                Assert.IsFalse(budget.TryQueue(0));
                budget.Dequeue();
                budget.Dequeue();
                Assert.AreEqual(0, budget.Snapshot().Queued);
                Assert.AreEqual(2L * int.MaxValue, budget.Snapshot().Bytes);

                // At exactly 4 GiB - 1, adding a byte must never spill into the count.
                int last = limit == uint.MaxValue ? 1 : 2;
                if (limit != long.MaxValue) Assert.IsFalse(budget.TryQueue(last + 1));
                Assert.IsTrue(budget.TryQueue(last));
                Assert.AreEqual(1, budget.Snapshot().Queued);
                Assert.AreEqual(2L * int.MaxValue + last, budget.Snapshot().Bytes);
                if (limit != long.MaxValue) Assert.IsFalse(budget.TryQueue(1));
                Assert.IsTrue(budget.TryQueue(0));
                Assert.AreEqual(2, budget.Snapshot().Queued);
                budget.ReleaseBytes(int.MaxValue);
                budget.Dequeue();
                Assert.IsTrue(budget.TryQueue(int.MaxValue));
                Assert.AreEqual(2, budget.Snapshot().Queued);
                budget.Dequeue();
                budget.Dequeue();
                budget.ReleaseBytes(0);
                budget.ReleaseBytes(last);
                budget.ReleaseBytes(int.MaxValue);
                budget.ReleaseBytes(int.MaxValue);
                Assert.AreEqual(0, budget.Snapshot().Queued);
                Assert.AreEqual(0L, budget.Snapshot().Bytes);
            }
        }

        [TestMethod, Timeout(15000)]
        public void ConcurrentAdmissionAndSeparateReleaseNeverMixInputCounters()
        {
            foreach (long bytes in new[] { 48L, 7L * 1024 * 1024 * 1024 })
            {
                var budget = new LoadBudget(new RpcLimits { QueuedCalls = 5, QueuedBytes = bytes });
                int size = bytes == 48 ? 16 : int.MaxValue;
                for (int round = 0; round < 32; ++round)
                {
                    int accepted = 0;
                    Parallel.For(0, 128, _ =>
                    {
                        if (budget.TryQueue(size)) Interlocked.Increment(ref accepted);
                    });
                    Assert.AreEqual(3, accepted);
                    Assert.AreEqual(accepted, budget.Snapshot().Queued);
                    Assert.AreEqual(3L * size, budget.Snapshot().Bytes);
                    Parallel.For(0, 3, _ => budget.Dequeue());
                    Assert.IsFalse(budget.TryQueue(size));
                    Parallel.For(0, 128, _ => budget.TryQueue(0));
                    Assert.AreEqual(5, budget.Snapshot().Queued);
                    Parallel.For(0, 3, _ => budget.ReleaseBytes(size));
                    Assert.IsFalse(budget.TryQueue(1));
                    Parallel.For(0, 5, _ => budget.Dequeue());
                    Assert.AreEqual(0, budget.Snapshot().Queued);
                    Assert.AreEqual(0L, budget.Snapshot().Bytes);
                }

                Parallel.For(0, 50000, _ =>
                {
                    if (!budget.TryQueue(size)) return;
                    var state = budget.Snapshot();
                    if (state.Queued is < 1 or > 3 || state.Bytes > bytes || state.Bytes < (long)state.Queued * size ||
                        state.Bytes % size != 0) throw new InvalidOperationException("Inconsistent input snapshot");
                    budget.Dequeue();
                    budget.ReleaseBytes(size);
                });
                Assert.AreEqual(0, budget.Snapshot().Queued);
                Assert.AreEqual(0L, budget.Snapshot().Bytes);
            }
        }

        [TestMethod, Timeout(15000)]
        public void RunningLimitRemainsExactDuringConcurrentAdmissionAndRelease()
        {
            const int limit = 3;
            var budget = new LoadBudget(new RpcLimits { RunningCalls = limit });
            for (int round = 0; round < 32; ++round)
            {
                int admitted = 0;
                Parallel.For(0, 256, _ =>
                {
                    if (budget.TryRun()) Interlocked.Increment(ref admitted);
                });
                Assert.AreEqual(limit, admitted);
                Assert.AreEqual(limit, budget.Snapshot().Running);
                Assert.IsFalse(budget.TryRun());
                Parallel.For(0, admitted, _ => budget.Finish());
                Assert.AreEqual(0, budget.Snapshot().Running);
            }

            int active = 0;
            Parallel.For(0, 50000, _ =>
            {
                if (!budget.TryRun()) return;
                int count = Interlocked.Increment(ref active);
                int running = budget.Snapshot().Running;
                if (count > limit || running is < 1 or > limit) throw new InvalidOperationException("Admission race");
                Interlocked.Decrement(ref active);
                budget.Finish();
            });
            Assert.AreEqual(0, active);
            Assert.AreEqual(0, budget.Snapshot().Running);
        }

        #region FixedStack Concurrency

        [TestMethod("FixedStack: N продюсеров + N консьюмеров, все элементы доставлены")]
        public async Task FixedStack_MultiProducerMultiConsumer_AllDelivered()
        {
            const int stackSize = 50;
            const int itemsPerProducer = 500;
            const int producerCount = 4;
            const int totalItems = producerCount * itemsPerProducer;

            var stack = new FixedStack<int>(stackSize, TimeSpan.FromSeconds(10));
            var cts = new CancellationTokenSource(30000);
            var results = new System.Collections.Concurrent.ConcurrentBag<int>();

            // Запускаем продюсеров
            var producers = new Task[producerCount];
            for (int p = 0; p < producerCount; p++)
            {
                int producerIdx = p;
                producers[p] = Task.Run(async () =>
                {
                    for (int i = 0; i < itemsPerProducer; i++)
                    {
                        await stack.Push(producerIdx * itemsPerProducer + i, cts.Token);
                    }
                });
            }

            // Запускаем консьюмеров (столько же)
            var consumers = new Task[producerCount];
            for (int c = 0; c < producerCount; c++)
            {
                consumers[c] = Task.Run(async () =>
                {
                    for (int i = 0; i < itemsPerProducer; i++)
                    {
                        int val = await stack.Pop(cts.Token);
                        results.Add(val);
                    }
                });
            }

            await Task.WhenAll(producers);
            await Task.WhenAll(consumers);

            Assert.AreEqual(totalItems, results.Count, "Не все элементы доставлены");
            Assert.AreEqual(0, stack.Count, "Стек должен быть пуст");

            // Проверяем что все уникальные ID присутствуют
            var sorted = results.OrderBy(x => x).ToArray();
            for (int i = 0; i < totalItems; i++)
            {
                Assert.AreEqual(i, sorted[i], $"Потерян элемент {i}");
            }
        }

        [TestMethod("FixedStack: переполнение стека — продюсеры ждут, ничего не теряется")]
        public async Task FixedStack_Overflow_ProducersWaitNoLoss()
        {
            const int stackSize = 5;
            const int totalItems = 200;

            var stack = new FixedStack<int>(stackSize, TimeSpan.FromSeconds(10));
            var cts = new CancellationTokenSource(15000);
            var results = new System.Collections.Concurrent.ConcurrentBag<int>();

            var producer = Task.Run(async () =>
            {
                for (int i = 0; i < totalItems; i++)
                    await stack.Push(i, cts.Token);
            });

            var consumer = Task.Run(async () =>
            {
                for (int i = 0; i < totalItems; i++)
                    results.Add(await stack.Pop(cts.Token));
            });

            await Task.WhenAll(producer, consumer);
            Assert.AreEqual(totalItems, results.Count);
        }

        [TestMethod("FixedStack: CancellationToken корректно останавливает все потоки")]
        public async Task FixedStack_Cancellation_StopsAll()
        {
            var stack = new FixedStack<int>(2, TimeSpan.FromSeconds(30));
            var cts = new CancellationTokenSource(200);

            // Запускаем Pop на пустом стеке — зависнет до отмены
            var popTask = Task.Run(async () => await stack.Pop(cts.Token));
            // Запускаем Push на полном стеке
            await stack.Push(1, CancellationToken.None);
            await stack.Push(2, CancellationToken.None);
            var pushTask = Task.Run(async () => await stack.Push(3, cts.Token));

            await Task.WhenAll(popTask, pushTask);
            // Не зависло — тест прошёл
        }

        #endregion

        #region InputStackBuffer Concurrency

        [TestMethod("InputStackBuffer: конкурентные Push/Pop не теряют данные")]
        public async Task InputStackBuffer_ConcurrentPushPop_NoLoss()
        {
            const int itemCount = 100;
            const int bufferSize = 20;
            const int capacity = 50000;

            var buffer = new InputStackBuffer(bufferSize, capacity);
            var cts = new CancellationTokenSource(15000);
            var results = new System.Collections.Concurrent.ConcurrentBag<int>();

            var producer = Task.Run(async () =>
            {
                for (int i = 0; i < itemCount; i++)
                {
                    var fakeArray = new FakeArray(100 + i);
                    await buffer.Push(fakeArray, cts.Token);
                }
            });

            var consumer = Task.Run(async () =>
            {
                for (int i = 0; i < itemCount; i++)
                {
                    var handle = await buffer.Pop(cts.Token);
                    if (handle.Buffer != null)
                        results.Add(handle.Buffer.Bytes.Length);
                    handle.Dispose();
                }
            });

            await Task.WhenAll(producer, consumer);
            Assert.AreEqual(itemCount, results.Count);
            Assert.AreEqual(0, buffer.OccupiedCapacity, "Ёмкость должна быть полностью освобождена");
            Assert.AreEqual(0, buffer.Count, "Стек должен быть пуст");
        }

        [TestMethod("InputStackBuffer: capacity-лимит работает при конкурентном доступе")]
        public async Task InputStackBuffer_CapacityLimit_ConcurrentAccess()
        {
            // Лимит 500 байт, элементы по 200 — максимум 2 одновременно
            var buffer = new InputStackBuffer(10, 500);
            var cts = new CancellationTokenSource(10000);
            int maxObservedCapacity = 0;
            object lockObj = new object();

            const int totalItems = 50;

            var producer = Task.Run(async () =>
            {
                for (int i = 0; i < totalItems; i++)
                {
                    await buffer.Push(new FakeArray(200), cts.Token);
                    lock (lockObj)
                    {
                        int cur = buffer.OccupiedCapacity;
                        if (cur > maxObservedCapacity)
                            maxObservedCapacity = cur;
                    }
                }
            });

            var consumer = Task.Run(async () =>
            {
                for (int i = 0; i < totalItems; i++)
                {
                    var handle = await buffer.Pop(cts.Token);
                    handle.Dispose();
                }
            });

            await Task.WhenAll(producer, consumer);

            // capacity может кратковременно превысить лимит (by design — push добавляет если место есть,
            // а потом ещё один элемент может пролезть), но не должна быть дикой
            Assert.IsTrue(maxObservedCapacity <= 500 + 200,
                $"Capacity превысил лимит+элемент: {maxObservedCapacity}");
        }

        #endregion

        #region NGCArray Concurrency

        [TestMethod("NGCArray: конкурентные alloc/dispose не повреждают пул")]
        public async Task NGCArray_ConcurrentAllocDispose_NoCrash()
        {
            const int threads = 4;
            const int iterations = 200;

            var tasks = new Task[threads];
            for (int t = 0; t < threads; t++)
            {
                tasks[t] = Task.Run(() =>
                {
                    for (int i = 0; i < iterations; i++)
                    {
                        var arr = new NGCArray(64 + (i % 10) * 32);
                        Assert.IsNotNull(arr.Bytes);
                        Assert.IsTrue(arr.Bytes.Length >= 64);
                        arr.Dispose();
                    }
                });
            }

            await Task.WhenAll(tasks);
            // Не упало — пул работает корректно при конкурентном доступе
        }

        #endregion
    }
}
