using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using EMI;
using EMI.Handshake;
using EMI.MyException;
using EMI.Network;

namespace EMI.Test
{
    [TestClass]
    public class Test_Handshake
    {
        // Соединённая пара fake-клиентов: send одного = recv другого.
        private static (FakeNetworkClient client, FakeNetworkClient server) Pair()
        {
            var c2s = new ConcurrentQueue<byte[]>();
            var s2c = new ConcurrentQueue<byte[]>();
            var client = new FakeNetworkClient(sendQueue: c2s, recvQueue: s2c);
            var server = new FakeNetworkClient(sendQueue: s2c, recvQueue: c2s);
            return (client, server);
        }

        private static EMIHandshake.Config Cfg(
            EMICapabilities local = EMICapabilities.None,
            EMICapabilities required = EMICapabilities.None,
            string gameVersion = null,
            GameVersionPolicy policy = GameVersionPolicy.Disabled,
            GameVersionValidator validator = null)
        {
            return new EMIHandshake.Config
            {
                LocalCapabilities = local,
                RequiredCapabilities = required,
                GameVersion = gameVersion,
                GameVersionPolicy = policy,
                GameVersionValidator = validator,
            };
        }

        private static async Task<(EMIHandshake.Result client, EMIHandshake.Result server)> Run(
            FakeNetworkClient c, FakeNetworkClient s, EMIHandshake.Config clientCfg, EMIHandshake.Config serverCfg)
        {
            var ct = new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token;
            var serverTask = EMIHandshake.PerformServer(s, serverCfg, ct);
            var clientTask = EMIHandshake.PerformClient(c, clientCfg, ct);
            await Task.WhenAll(serverTask, clientTask).ConfigureAwait(false);
            return (clientTask.Result, serverTask.Result);
        }

        [TestMethod("Handshake: базовый успех (нет фич, версия игры выключена)")]
        public async Task Success_Defaults()
        {
            var (c, s) = Pair();
            var (cr, sr) = await Run(c, s, Cfg(), Cfg());
            Assert.AreEqual(EMICapabilities.None, cr.Negotiated);
            Assert.AreEqual(EMICapabilities.None, sr.Negotiated);
        }

        [TestMethod("Handshake: возможности согласуются как пересечение")]
        public async Task Capabilities_Intersection()
        {
            var (c, s) = Pair();
            // обе стороны поддерживают OrderedRpc
            var cfg = Cfg(local: EMICapabilities.OrderedRpc);
            var (cr, sr) = await Run(c, s, cfg, cfg);
            Assert.AreEqual(EMICapabilities.OrderedRpc, cr.Negotiated);
            Assert.AreEqual(EMICapabilities.OrderedRpc, sr.Negotiated);
        }

        [TestMethod("Handshake: поддержка одной стороной не попадает в пересечение")]
        public async Task Capabilities_OneSided_NotNegotiated()
        {
            var (c, s) = Pair();
            var client = Cfg(local: EMICapabilities.OrderedRpc);   // клиент умеет
            var server = Cfg(local: EMICapabilities.None);          // сервер нет
            var (cr, sr) = await Run(c, s, client, server);
            Assert.AreEqual(EMICapabilities.None, cr.Negotiated);
            Assert.AreEqual(EMICapabilities.None, sr.Negotiated);
        }

        [TestMethod("Handshake: отсутствие обязательной возможности у пира → отказ")]
        public async Task RequiredCapability_Missing_Rejects()
        {
            var (c, s) = Pair();
            // сервер ТРЕБУЕТ OrderedRpc, клиент его не поддерживает
            var server = Cfg(local: EMICapabilities.OrderedRpc, required: EMICapabilities.OrderedRpc);
            var client = Cfg(local: EMICapabilities.None);

            var ct = new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token;
            var serverTask = EMIHandshake.PerformServer(s, server, ct);
            var clientTask = EMIHandshake.PerformClient(c, client, ct);

            var ex = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(
                async () => await serverTask.ConfigureAwait(false)).ConfigureAwait(false);
            Assert.AreEqual(HandshakeRejectReason.RequiredCapabilityMissing, ex.Reason);

            // клиент получает Reject и тоже падает с той же причиной
            var cex = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(
                async () => await clientTask.ConfigureAwait(false)).ConfigureAwait(false);
            Assert.AreEqual(HandshakeRejectReason.RequiredCapabilityMissing, cex.Reason);
        }

        [TestMethod("Handshake: версия игры Exact совпадает → успех")]
        public async Task GameVersion_Exact_Match()
        {
            var (c, s) = Pair();
            var cfg = Cfg(gameVersion: "1.4.2", policy: GameVersionPolicy.Exact);
            var (cr, sr) = await Run(c, s, cfg, cfg);
            Assert.AreEqual("1.4.2", cr.PeerGameVersion);
            Assert.AreEqual("1.4.2", sr.PeerGameVersion);
        }

        [TestMethod("Handshake: версия игры Exact различается → отказ GameVersionRejected")]
        public async Task GameVersion_Exact_Mismatch_Rejects()
        {
            var (c, s) = Pair();
            var server = Cfg(gameVersion: "1.4.2", policy: GameVersionPolicy.Exact);
            var client = Cfg(gameVersion: "1.5.0", policy: GameVersionPolicy.Exact);

            var ct = new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token;
            var serverTask = EMIHandshake.PerformServer(s, server, ct);
            var clientTask = EMIHandshake.PerformClient(c, client, ct);

            var ex = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(
                async () => await serverTask.ConfigureAwait(false)).ConfigureAwait(false);
            Assert.AreEqual(HandshakeRejectReason.GameVersionRejected, ex.Reason);
        }

        [TestMethod("Handshake: Custom-политика версии игры принимает решение")]
        public async Task GameVersion_Custom_Allows()
        {
            var (c, s) = Pair();
            // сервер разрешает любой клиент с тем же major
            GameVersionValidator sameMajor = (string local, string remote, out string reason) =>
            {
                reason = null;
                var lm = (local ?? "").Split('.')[0];
                var rm = (remote ?? "").Split('.')[0];
                if (lm == rm) return true;
                reason = $"major mismatch {lm} != {rm}";
                return false;
            };
            var server = Cfg(gameVersion: "2.0.0", policy: GameVersionPolicy.Custom, validator: sameMajor);
            var client = Cfg(gameVersion: "2.9.9", policy: GameVersionPolicy.Disabled);
            var (cr, sr) = await Run(c, s, client, server);
            Assert.AreEqual("2.9.9", sr.PeerGameVersion);
        }

        [TestMethod("Handshake: Custom-политика отклоняет с причиной")]
        public async Task GameVersion_Custom_Rejects()
        {
            var (c, s) = Pair();
            GameVersionValidator sameMajor = (string local, string remote, out string reason) =>
            {
                reason = "custom says no";
                return false;
            };
            var server = Cfg(gameVersion: "2.0.0", policy: GameVersionPolicy.Custom, validator: sameMajor);
            var client = Cfg(gameVersion: "3.0.0", policy: GameVersionPolicy.Disabled);

            var ct = new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token;
            var serverTask = EMIHandshake.PerformServer(s, server, ct);
            var clientTask = EMIHandshake.PerformClient(c, client, ct);

            var ex = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(
                async () => await serverTask.ConfigureAwait(false)).ConfigureAwait(false);
            Assert.AreEqual(HandshakeRejectReason.GameVersionRejected, ex.Reason);
            StringAssert.Contains(ex.Message, "custom says no");
        }

        [TestMethod("Handshake: бросающий Custom-валидатор не роняет коннект неведомо чем")]
        public async Task GameVersion_Custom_Throws_MappedToReject()
        {
            var (c, s) = Pair();
            GameVersionValidator boom = (string local, string remote, out string reason) =>
            {
                reason = null;
                throw new InvalidOperationException("boom");
            };
            var server = Cfg(gameVersion: "1.0.0", policy: GameVersionPolicy.Custom, validator: boom);
            var client = Cfg(policy: GameVersionPolicy.Disabled);

            var ct = new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token;
            var serverTask = EMIHandshake.PerformServer(s, server, ct);
            var clientTask = EMIHandshake.PerformClient(c, client, ct);

            var ex = await Assert.ThrowsExceptionAsync<EMIHandshakeException>(
                async () => await serverTask.ConfigureAwait(false)).ConfigureAwait(false);
            Assert.AreEqual(HandshakeRejectReason.GameVersionRejected, ex.Reason);
        }
    }
}
