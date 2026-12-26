
using EMI.NGC;
using System.Diagnostics;

namespace Test.NetTCP
{
    [TestClass]
    public class UnitTest_NetTCP
    {
        readonly static INetworkService Service = NetTCPService.Service;
        const int Port = 30000;

        [TestMethod("Проверка подключения")]
        public void Test1()
        {
            var env = new TestService();
            try
            {
                var status = env.Connect(Service, Port);
                Assert.IsTrue(status);
                Assert.IsTrue(env.Client1.IsConnect);
                Assert.IsTrue(env.Client2.IsConnect);
                Assert.IsTrue(status);
            }
            finally
            {
                env.Stop();
            }
        }

        [TestMethod("Отправка короткого сообщения")]
        public async Task Test2()
        {
            using CancellationTokenSource cts = new(5000);
            var env = new TestService();
            try
            {
                Assert.IsTrue(env.Connect(Service, Port));
                var array = new NGCArray(512);

                Random random=new();
                random.NextBytes(array.Bytes);

                await env.Client1.Send(array, true, cts.Token);
                var acceptArray = await env.Client2.AcceptPacket(array.Length, cts.Token);

                CollectionAssert.AreEqual(array.Bytes, acceptArray.Bytes);

                array.Dispose();
                acceptArray.Dispose();
            }
            finally
            {
                env.Stop();
            }
        }

        [TestMethod("Передача сообщения на 256 МиБ")]
        public async Task Test3()
        {
            using CancellationTokenSource cts = new(60000);
            var env = new TestService();
            try
            {
                Assert.IsTrue(env.Connect(Service, Port));
                var array = new NGCArray(1024*1024*256); //256 MB

                Random random = new();
                random.NextBytes(array.Bytes);

                var sending = env.Client1.Send(array, true, cts.Token);
                var acceptArray = await env.Client2.AcceptPacket(array.Length, cts.Token);

                await sending;
                Assert.AreEqual(array.Length, acceptArray.Length);
                byte[] a = array.Bytes;
                byte[] b = acceptArray.Bytes;

                for(int i=0;i < array.Length; i++)
                {
                    if (a[i] != b[i])
                    {
                        Assert.Fail();
                    }
                }

                array.Dispose();
                acceptArray.Dispose();
            }
            finally
            {
                env.Stop();
            }
        }
    }

    public class TestService
    {
        public INetworkServer Server = null!;
        public INetworkClient Client1 = null!;
        public INetworkClient Client2 = null!;

        public bool Connect(INetworkService service, int port)
        {
            try
            {
                using CancellationTokenSource cts = new (5000);

                Server = service.GetNewServer();
                Client1 = service.GetNewClient();

                Server.StartServer("any#" + port);
                Task<bool> status = Client1.Connect("localhost#" + port, cts.Token);

                Client2 = Server.AcceptClient(cts.Token).Result;
                return status.Result;
            }
            catch
            {
                Stop();
                return false;
            }
        }

        public void Stop()
        {
            try
            {
                Client1.Disconnect("");
            }
            catch { }
            try
            {
                Client2?.Disconnect("");
                Server.StopServer();
            }
            catch { }
        }
    }
}
