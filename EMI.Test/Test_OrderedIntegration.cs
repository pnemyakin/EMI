using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EMI.Indicators;
using EMI.Network;
using EMI.Network.NetTCPV3;

namespace EMI.Test
{
    /// <summary>
    /// Интеграционные тесты строгой очерёдности (RPC_Ordered) end-to-end на реальном TCP.
    /// Проверяют wire-формат, маршрутизацию в reorder-буфер и доставку по порядку.
    /// </summary>
    [TestClass]
    public class Test_OrderedIntegration
    {
        private static int _nextPort = 38200;
        private static int GetPort() => Interlocked.Increment(ref _nextPort);

        private class Env : IDisposable
        {
            public Server Server = null!;
            public Client ServerClient = null!;
            public Client Client = null!;

            public static async Task<Env> CreateAsync()
            {
                var env = new Env();
                int port = GetPort();

                env.Server = new Server(NetTCPV3Service.Service);
                env.Server.Start($"any#{port}");

                env.Client = new Client(NetTCPV3Service.Service);
                // Получатель исполняет обработчики строго последовательно (inline),
                // чтобы порядок старта = порядок seq был наблюдаем детерминированно.
                env.Client.Dispatcher = InlineDispatcher.Instance;

                using var cts = new CancellationTokenSource(10000);
                var acceptTask = env.Server.Accept();
                var ok = await env.Client.Connect($"127.0.0.1#{port}", cts.Token);
                if (!ok) throw new Exception("Connect returned false");
                env.ServerClient = await acceptTask;
                return env;
            }

            public void Dispose()
            {
                try { Client?.Disconnect("test cleanup"); } catch { }
                try { Server?.Stop(); } catch { }
            }
        }

        [TestMethod("Ordered: глобальный OrderedGuaranteed доставляет вызовы по порядку")]
        [Timeout(20000)]
        public async Task Ordered_Global_PreservesOrder()
        {
            using var env = await Env.CreateAsync();

            // Отправитель (серверный клиент) шлёт все guaranteed-вызовы упорядоченно.
            env.ServerClient.OrderedGuaranteed = true;

            var received = new List<int>();
            var indicator = new Indicator.Func<int>("OrderedCounter");
            env.Client.LocalRPC.RegisterMethod<int>((n) =>
            {
                lock (received) received.Add(n);
            }, indicator);

            const int count = 200;
            for (int i = 0; i < count; i++)
                await indicator.RCall(i, env.ServerClient, RCType.Guaranteed);

            for (int retry = 0; retry < 100 && received.Count < count; retry++)
                await Task.Delay(50);

            Assert.AreEqual(count, received.Count, "должны прийти все вызовы");
            // Порядок обязан совпасть с порядком отправки (без сортировки).
            for (int i = 0; i < count; i++)
                Assert.AreEqual(i, received[i], $"нарушен порядок на позиции {i}");
        }

        [TestMethod("Ordered: точечный канал упорядочивает только выбранный метод")]
        [Timeout(20000)]
        public async Task Ordered_PerMethod_Channel()
        {
            using var env = await Env.CreateAsync();

            var ordered = new List<int>();
            var indicator = new Indicator.Func<int>("PerMethodOrdered");
            env.Client.LocalRPC.RegisterMethod<int>((n) =>
            {
                lock (ordered) ordered.Add(n);
            }, indicator);

            // Упорядочиваем только этот метод на канале 3.
            env.ServerClient.SetOrderedChannel(indicator.ID, 3);

            const int count = 150;
            for (int i = 0; i < count; i++)
                await indicator.RCall(i, env.ServerClient, RCType.Guaranteed);

            for (int retry = 0; retry < 100 && ordered.Count < count; retry++)
                await Task.Delay(50);

            Assert.AreEqual(count, ordered.Count);
            for (int i = 0; i < count; i++)
                Assert.AreEqual(i, ordered[i], $"нарушен порядок на позиции {i}");
        }

        [TestMethod("Ordered: выключено по умолчанию — обычная доставка работает")]
        [Timeout(20000)]
        public async Task Ordered_Disabled_ByDefault()
        {
            using var env = await Env.CreateAsync();
            // OrderedGuaranteed не трогаем (false) — вызовы идут как RPC_Simple.

            int sum = 0;
            var indicator = new Indicator.Func<int>("PlainCounter");
            env.Client.LocalRPC.RegisterMethod<int>((n) =>
            {
                Interlocked.Add(ref sum, n);
            }, indicator);

            const int count = 100;
            for (int i = 0; i < count; i++)
                await indicator.RCall(i, env.ServerClient, RCType.Guaranteed);

            for (int retry = 0; retry < 100 && sum < 4950; retry++)
                await Task.Delay(50);

            Assert.AreEqual(4950, sum, "сумма 0..99");
        }
    }
}
