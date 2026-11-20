using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using SmartPackager;

namespace EMI.Handshake
{
    using MyException;
    using NGC;
    using Network;

    /// <summary>
    /// EMI-уровневый handshake: согласование версии библиотеки (точное равенство),
    /// версии игры (настраиваемая политика) и возможностей (пересечение) ДО RPC-трафика.
    /// Работает на <see cref="INetworkClient"/> поверх любого транспорта, в том числе
    /// когда middleware выключен (тогда это единственный обмен до старта RPC).
    /// </summary>
    internal static class EMIHandshake
    {
        // Фиксированные части пакуем SmartPackager'ом (как DPack), переменные
        // (версия игры, текст причины) — length-префиксом (как middleware-handshake).
        private static readonly Packager.M<ushort, byte> Prefix = Packager.Create<ushort, byte>();
        private const int PrefixSize = 3;                 // magic(2) + msgType(1)
        private static readonly Packager.M<byte, ulong> HelloBody = Packager.Create<byte, ulong>();
        private const int HelloBodySize = 9;              // proto(1) + caps(8)

        private const int HandshakeMax = 4096;
        private const int MaxTextBytes = 1024;

        /// <summary>Конфигурация локальной стороны для handshake.</summary>
        public struct Config
        {
            /// <summary>Что поддерживает эта сторона (для пересечения).</summary>
            public EMICapabilities LocalCapabilities;
            /// <summary>Что обязан поддерживать пир (иначе отказ).</summary>
            public EMICapabilities RequiredCapabilities;
            /// <summary>Версия игры этой стороны (может быть null/пустой при Disabled).</summary>
            public string GameVersion;
            /// <summary>Правило проверки версии игры пира.</summary>
            public GameVersionPolicy GameVersionPolicy;
            /// <summary>Делегат-решатель для <see cref="GameVersionPolicy.Custom"/>.</summary>
            public GameVersionValidator GameVersionValidator;
        }

        /// <summary>Итог успешного handshake.</summary>
        public struct Result
        {
            /// <summary>Согласованные возможности (пересечение сторон).</summary>
            public EMICapabilities Negotiated;
            /// <summary>Версия игры пира (для логов).</summary>
            public string PeerGameVersion;
        }

        /// <summary>Внутренний сигнал «наша сторона решила отказать» — несёт причину для Reject-пакета.</summary>
        private sealed class RejectSignal : Exception
        {
            public readonly HandshakeRejectReason Reason;
            public RejectSignal(HandshakeRejectReason reason, string text) : base(text) { Reason = reason; }
        }

        /// <summary>
        /// Handshake на стороне КЛИЕНТА (инициатор): шлёт Hello, читает ответ сервера,
        /// валидирует его своей политикой, подтверждает Accept либо отказывает.
        /// </summary>
        /// <exception cref="EMIHandshakeException">несовместимость или повреждённый обмен</exception>
        public static async Task<Result> PerformClient(INetworkClient client, Config cfg, CancellationToken token)
        {
            // 1. Client → Hello
            await Send(client, BuildHello(cfg), token).ConfigureAwait(false);

            // 2. читаем ответ сервера (Hello или Reject)
            Incoming srv = await Receive(client, token).ConfigureAwait(false);
            if (srv.Type == EMIProtocol.MessageType.Reject)
                throw new EMIHandshakeException(srv.RejectReason, "peer rejected: " + srv.RejectText);
            if (srv.Type != EMIProtocol.MessageType.Hello)
                throw Fail(client, HandshakeRejectReason.MalformedHandshake, "expected server Hello", token);

            // 3. валидируем сервера своей политикой; при отказе шлём Reject и рвём
            EMICapabilities negotiated;
            try
            {
                negotiated = Validate(cfg, srv);
            }
            catch (RejectSignal rs)
            {
                throw Fail(client, rs.Reason, rs.Message, token);
            }

            // 4. Client → Accept (сервер ждёт финального вердикта)
            await Send(client, BuildAccept(), token).ConfigureAwait(false);
            return new Result { Negotiated = negotiated, PeerGameVersion = srv.GameVersion };
        }

        /// <summary>
        /// Handshake на стороне СЕРВЕРА: читает Hello клиента, валидирует своей политикой,
        /// отвечает Hello либо Reject, затем ждёт финальный Accept клиента.
        /// </summary>
        /// <exception cref="EMIHandshakeException">несовместимость или повреждённый обмен</exception>
        public static async Task<Result> PerformServer(INetworkClient client, Config cfg, CancellationToken token)
        {
            // 1. читаем Hello клиента
            Incoming cli = await Receive(client, token).ConfigureAwait(false);
            if (cli.Type == EMIProtocol.MessageType.Reject)
                throw new EMIHandshakeException(cli.RejectReason, "peer rejected: " + cli.RejectText);
            if (cli.Type != EMIProtocol.MessageType.Hello)
                throw Fail(client, HandshakeRejectReason.MalformedHandshake, "expected client Hello", token);

            // 2. валидируем клиента; при отказе шлём Reject и рвём
            EMICapabilities negotiated;
            try
            {
                negotiated = Validate(cfg, cli);
            }
            catch (RejectSignal rs)
            {
                throw Fail(client, rs.Reason, rs.Message, token);
            }

            // 3. Server → Hello
            await Send(client, BuildHello(cfg), token).ConfigureAwait(false);

            // 4. ждём финальный вердикт клиента (Accept или Reject)
            Incoming ack = await Receive(client, token).ConfigureAwait(false);
            if (ack.Type == EMIProtocol.MessageType.Reject)
                throw new EMIHandshakeException(ack.RejectReason, "peer rejected: " + ack.RejectText);
            if (ack.Type != EMIProtocol.MessageType.Accept)
                throw Fail(client, HandshakeRejectReason.MalformedHandshake, "expected client Accept", token);

            return new Result { Negotiated = negotiated, PeerGameVersion = cli.GameVersion };
        }

        /// <summary>
        /// Валидирует входящий Hello пира по локальной конфигурации.
        /// Возвращает согласованные возможности (пересечение) либо бросает <see cref="RejectSignal"/>.
        /// </summary>
        private static EMICapabilities Validate(Config cfg, Incoming peer)
        {
            // 1. Версия протокола библиотеки — строгое равенство.
            if (peer.ProtocolVersion != EMIProtocol.ProtocolVersion)
                throw new RejectSignal(HandshakeRejectReason.LibraryVersionMismatch,
                    $"library protocol version mismatch: local={EMIProtocol.ProtocolVersion}, peer={peer.ProtocolVersion}");

            // 2. Версия игры — по выбранной политике.
            ValidateGameVersion(cfg, peer.GameVersion);

            // 3. Обязательные для нас возможности должны быть у пира.
            var missing = cfg.RequiredCapabilities & ~peer.Capabilities;
            if (missing != EMICapabilities.None)
                throw new RejectSignal(HandshakeRejectReason.RequiredCapabilityMissing,
                    $"peer is missing required capability(ies): {missing}");

            // 4. Согласованный набор — пересечение поддерживаемого обеими сторонами.
            return cfg.LocalCapabilities & peer.Capabilities;
        }

        /// <summary>Проверка версии игры согласно <see cref="GameVersionPolicy"/>.</summary>
        private static void ValidateGameVersion(Config cfg, string remote)
        {
            switch (cfg.GameVersionPolicy)
            {
                case GameVersionPolicy.Disabled:
                    return;
                case GameVersionPolicy.Exact:
                    if (!string.Equals(cfg.GameVersion ?? "", remote ?? "", StringComparison.Ordinal))
                        throw new RejectSignal(HandshakeRejectReason.GameVersionRejected,
                            $"game version mismatch: local='{cfg.GameVersion}', peer='{remote}'");
                    return;
                case GameVersionPolicy.Custom:
                    if (cfg.GameVersionValidator == null)
                        throw new RejectSignal(HandshakeRejectReason.GameVersionRejected,
                            "GameVersionPolicy.Custom set but no validator provided");
                    bool ok;
                    string reason;
                    try
                    {
                        ok = cfg.GameVersionValidator(cfg.GameVersion, remote, out reason);
                    }
                    catch (Exception ex)
                    {
                        // Кривая пользовательская политика не должна ронять коннект неведомо чем.
                        throw new RejectSignal(HandshakeRejectReason.GameVersionRejected,
                            "game version validator threw: " + ex.Message);
                    }
                    if (!ok)
                        throw new RejectSignal(HandshakeRejectReason.GameVersionRejected,
                            reason ?? "rejected by custom game version policy");
                    return;
                default:
                    throw new RejectSignal(HandshakeRejectReason.GameVersionRejected,
                        "unknown game version policy");
            }
        }

        /// <summary>Шлёт Reject пиру (best-effort) и бросает <see cref="EMIHandshakeException"/>.</summary>
        private static EMIHandshakeException Fail(INetworkClient client, HandshakeRejectReason reason, string text, CancellationToken token)
        {
            try { Send(client, BuildReject(reason, text), token).GetAwaiter().GetResult(); }
            catch { /* пир мог уже отвалиться — причину всё равно бросаем ниже */ }
            return new EMIHandshakeException(reason, text);
        }

        // ---- Сборка пакетов ----

        private static EasyArray BuildHello(Config cfg)
        {
            byte[] gv = string.IsNullOrEmpty(cfg.GameVersion)
                ? Array.Empty<byte>()
                : Encoding.UTF8.GetBytes(cfg.GameVersion);
            if (gv.Length > MaxTextBytes)
                throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake,
                    $"game version too long ({gv.Length} > {MaxTextBytes} bytes)");

            int size = PrefixSize + HelloBodySize + 2 + gv.Length;
            var arr = new EasyArray(size);
            byte[] b = arr.Bytes;
            Prefix.PackUP(b, 0, EMIProtocol.Magic, (byte)EMIProtocol.MessageType.Hello);
            HelloBody.PackUP(b, PrefixSize, EMIProtocol.ProtocolVersion, (ulong)cfg.LocalCapabilities);
            int p = PrefixSize + HelloBodySize;
            b[p++] = (byte)(gv.Length & 0xFF);
            b[p++] = (byte)((gv.Length >> 8) & 0xFF);
            if (gv.Length > 0) Buffer.BlockCopy(gv, 0, b, p, gv.Length);
            return arr;
        }

        private static EasyArray BuildAccept()
        {
            var arr = new EasyArray(PrefixSize);
            Prefix.PackUP(arr.Bytes, 0, EMIProtocol.Magic, (byte)EMIProtocol.MessageType.Accept);
            return arr;
        }

        private static EasyArray BuildReject(HandshakeRejectReason reason, string text)
        {
            byte[] tb = string.IsNullOrEmpty(text) ? Array.Empty<byte>() : Encoding.UTF8.GetBytes(text);
            if (tb.Length > MaxTextBytes) // причина диагностическая — просто подрезаем
            {
                var cut = new byte[MaxTextBytes];
                Buffer.BlockCopy(tb, 0, cut, 0, MaxTextBytes);
                tb = cut;
            }

            int size = PrefixSize + 1 + 2 + tb.Length;
            var arr = new EasyArray(size);
            byte[] b = arr.Bytes;
            Prefix.PackUP(b, 0, EMIProtocol.Magic, (byte)EMIProtocol.MessageType.Reject);
            int p = PrefixSize;
            b[p++] = (byte)reason;
            b[p++] = (byte)(tb.Length & 0xFF);
            b[p++] = (byte)((tb.Length >> 8) & 0xFF);
            if (tb.Length > 0) Buffer.BlockCopy(tb, 0, b, p, tb.Length);
            return arr;
        }

        // ---- IO ----

        private static async Task Send(INetworkClient client, EasyArray packet, CancellationToken token)
        {
            await client.Send(packet, true, token).ConfigureAwait(false);
        }

        private static async Task<Incoming> Receive(INetworkClient client, CancellationToken token)
        {
            var recv = await client.AcceptPacket(HandshakeMax, token).ConfigureAwait(false);
            try { token.ThrowIfCancellationRequested(); return Parse(recv); }
            finally { recv.Dispose(); }
        }

        /// <summary>
        /// Разбирает входящий handshake-пакет. Бросает <see cref="EMIHandshakeException"/>
        /// при разрыве/мусоре/не-EMI пире (Reject такому слать бессмысленно).
        /// </summary>
        private static Incoming Parse(INGCArray recv)
        {
            if (recv.IsEmpty())
                throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake,
                    "peer disconnected during handshake");

            byte[] b = recv.Bytes;
            int o = recv.Offset;
            int len = recv.Length - o;
            int end = o + len;

            if (len < PrefixSize)
                throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake, "handshake packet too short");

            Prefix.UnPack(b, o, out ushort magic, out byte rawType);
            if (magic != EMIProtocol.Magic)
                throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake,
                    $"invalid handshake magic 0x{magic:X4}");

            var type = (EMIProtocol.MessageType)rawType;
            int p = o + PrefixSize;
            var msg = new Incoming { Type = type };

            switch (type)
            {
                case EMIProtocol.MessageType.Hello:
                    if (len < PrefixSize + HelloBodySize + 2)
                        throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake, "Hello truncated");
                    HelloBody.UnPack(b, p, out byte proto, out ulong caps);
                    p += HelloBodySize;
                    int gvLen = b[p] | (b[p + 1] << 8);
                    p += 2;
                    if (p + gvLen > end)
                        throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake, "Hello game version truncated");
                    msg.ProtocolVersion = proto;
                    msg.Capabilities = (EMICapabilities)caps;
                    msg.GameVersion = gvLen > 0 ? Encoding.UTF8.GetString(b, p, gvLen) : "";
                    return msg;

                case EMIProtocol.MessageType.Accept:
                    return msg;

                case EMIProtocol.MessageType.Reject:
                    if (len < PrefixSize + 1 + 2)
                        throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake, "Reject truncated");
                    msg.RejectReason = (HandshakeRejectReason)b[p++];
                    int tLen = b[p] | (b[p + 1] << 8);
                    p += 2;
                    if (p + tLen > end)
                        throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake, "Reject text truncated");
                    msg.RejectText = tLen > 0 ? Encoding.UTF8.GetString(b, p, tLen) : "";
                    return msg;

                default:
                    throw new EMIHandshakeException(HandshakeRejectReason.MalformedHandshake,
                        $"unknown handshake message type {rawType}");
            }
        }

        /// <summary>Разобранный входящий handshake-пакет.</summary>
        private struct Incoming
        {
            public EMIProtocol.MessageType Type;
            public byte ProtocolVersion;
            public EMICapabilities Capabilities;
            public string GameVersion;
            public HandshakeRejectReason RejectReason;
            public string RejectText;
        }
    }
}
