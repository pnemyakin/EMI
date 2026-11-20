using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Channels;

namespace EMI
{
    using EMI.DebugLog;
    using Handshake;
    using MyException;
    using Network;
    using NGC;

    /// <summary>
    /// Сервер
    /// </summary>
    public class Server
    {
        /// <summary>
        /// Отвечает за регистрирование удалённых процедур для последующего вызова
        /// </summary>
        public RPC RPC { get; private set; } = new RPC();
        /// <summary>
        /// Запущен ли сервер
        /// </summary>
        public bool IsRun { get; private set; }
        /// <summary>
        /// [Устанавливается для всех подключённых клиентов] Максимальный размер пакета который может отправить удалённый пользователь за один раз (если размер будет превышен - клиент будет отключен)
        /// </summary>
        public int MaxPacketAcceptSize = 1024 * 1024 * 64; //64 мегабайт
        /// <summary>
        /// [Устанавливается для всех подключённых клиентов] Частота опроса пинга
        /// </summary>
        public TimeSpan PingPollingInterval = new TimeSpan(0, 0, 0, 15);
        /// <summary>
        /// [Устанавливается для новых клиентов] Какие пакеты можно игнорировать при перезгрузке сети
        /// </summary>
        public RandomDropType RandomDrop = RandomDropType.NoGuaranteed;

        private CancellationTokenSource CancellationTokenSource;
        private List<Client> Clients;
        /// <summary>
        /// Журнал сервера и клиентов
        /// </summary>
        public readonly Logger Logger = new Logger();
        private readonly INetworkService Service;
        private INetworkServer LowServer;
        private bool _stopping;
        private Channel<Client> _accepted;
        /// <summary>Максимальное число одновременно принимаемых клиентов до выдачи из Accept.</summary>
        public int MaxPendingHandshakes { get; set; } = 128;
        /// <summary>
        /// Максимум одновременных незавершённых подключений с одного IP-адреса. Не даёт одной машине
        /// занять все слоты <see cref="MaxPendingHandshakes"/> молчащими соединениями. 0 = без ограничения.
        /// </summary>
        public int MaxPendingHandshakesPerAddress { get; set; } = 4;
        /// <summary>
        /// Максимум соединений (подключённых и ещё подключающихся) с одного IP-адреса.
        /// Учтите NAT: за одним адресом может быть несколько игроков. 0 = без ограничения.
        /// </summary>
        public int MaxConnectionsPerAddress { get; set; } = 32;
        private readonly Dictionary<string, int> _pendingByAddress = new Dictionary<string, int>();
        private readonly Dictionary<string, int> _connectedByAddress = new Dictionary<string, int>();
        /// <summary>Таймаут отсутствия входящих пакетов для клиентов сервера.</summary>
        public TimeSpan PingTimeout { get; set; } = TimeSpan.FromMinutes(1);


        /// <summary>Снимок подключённых клиентов.</summary>
        public Client[] ServerClients
        {
            get { lock (this) return Clients?.ToArray() ?? Array.Empty<Client>(); }
        }

        /// <summary>Имя сетевого сервиса.</summary>
        public string ServiceName => Service.ToString();
        /// <summary>
        /// Адресс по которому сервер слушает подключения
        /// </summary>
        public string Address;

        /// <summary>
        /// Происходит когда клиент подключился
        /// </summary>
        public event Action<Client> OnClientConnect;
        /// <summary>
        /// Происходит когда клиент отключается
        /// </summary>
        public event Action<Client> OnClientDisconnect;
        /// <summary>
        /// Вызывается раз в секунду для проверки пинга
        /// </summary>
        internal event Action PingSend;

        /// <summary>
        /// Цепочка middleware для всех новых клиентов (сжатие, шифрование).
        /// Устанавливать ДО Start(). Передать null для отключения (нулевой overhead).
        /// Порядок: compress → encrypt.
        /// Если используется UseEncryption/UseCompression — заполняется автоматически при Start().
        /// </summary>
        public IPacketMiddleware[] Middlewares { get; set; }

        /// <summary>
        /// Конфигурация ограничения частоты RPC-вызовов (защита от флуда).
        /// Устанавливать ДО Start(). null = без ограничений (по умолчанию).
        /// <para>
        /// Двухуровневая схема: soft-лимит дропает пакеты без отключения,
        /// hard-лимит кикает клиента при устойчивом злоупотреблении.
        /// </para>
        /// </summary>
        public RateLimitConfig RateLimit { get; set; }

        /// <summary>
        /// Включить AES-256-GCM шифрование. Ключ НЕ передаётся открытым текстом — его согласует
        /// <see cref="KeyExchange"/> (по умолчанию RSA key-transport). Устанавливать ДО Start().
        /// </summary>
        public bool UseEncryption { get; set; }

        /// <summary>
        /// Включить LZ4 сжатие.
        /// Устанавливать ДО Start().
        /// </summary>
        public bool UseCompression { get; set; }

        /// <summary>
        /// Стратегия согласования ключа шифрования (лестница уровней, см. docs).
        /// Если <see cref="UseEncryption"/>=true и здесь null — при Start() создаётся
        /// <see cref="Network.RsaKeyExchange.CreateServer()"/> (уровень 2: защита от прослушки,
        /// не от активного MITM). Для защиты от MITM задайте свою стратегию с фиксированной парой,
        /// а клиентам раздайте публичный ключ для пиннинга; для PSK — <see cref="Network.PreSharedKeyExchange"/>.
        /// </summary>
        public IKeyExchange KeyExchange { get; set; }

        /// <summary>
        /// Стратегия исполнения входящих RPC-обработчиков для всех клиентов сервера
        /// (на каком потоке и в каком порядке). По умолчанию <see cref="ThreadPoolDispatcher"/>.
        /// Наследуется каждым принятым клиентом. Для Unity/движков задайте общий
        /// <see cref="PumpDispatcher"/> и вызывайте <c>Pump()</c> из главного цикла. Никогда не null.
        /// </summary>
        public IRpcDispatcher Dispatcher
        {
            get => _dispatcher;
            set => _dispatcher = value ?? throw new ArgumentNullException(nameof(value));
        }
        private IRpcDispatcher _dispatcher = ThreadPoolDispatcher.Instance;

        /// <summary>
        /// Версия ИГРЫ этой стороны (приходит извне от приложения), согласуется в EMI-handshake
        /// отдельно от версии библиотеки. Проверяется согласно <see cref="GameVersionPolicy"/>.
        /// Устанавливать ДО Start().
        /// </summary>
        public string GameVersion { get; set; }

        /// <summary>
        /// Правило проверки версии игры подключающегося клиента (по умолчанию
        /// <see cref="Handshake.GameVersionPolicy.Disabled"/> — не проверяется). Устанавливать ДО Start().
        /// </summary>
        public GameVersionPolicy GameVersionPolicy { get; set; } = GameVersionPolicy.Disabled;

        /// <summary>
        /// Пользовательский решатель совместимости версий игры (для <see cref="Handshake.GameVersionPolicy.Custom"/>).
        /// </summary>
        public GameVersionValidator GameVersionValidator { get; set; }

        /// <summary>
        /// Таймаут EMI-handshake для каждого принимаемого клиента. По истечении клиент отклоняется
        /// с <see cref="HandshakeRejectReason.Timeout"/>. Устанавливать ДО Start().
        /// </summary>
        public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(15);

        /// <summary>Возможности, поддерживаемые сервером (для согласования). База — None.</summary>
        internal EMICapabilities LocalCapabilities => EMICapabilities.OrderedRpc;

        /// <summary>Возможности, обязательные для клиента (иначе отказ). База — None.</summary>
        internal EMICapabilities RequiredCapabilities => EMICapabilities.None;

        /// <summary>Собирает конфигурацию EMI-handshake из свойств сервера.</summary>
        internal EMIHandshake.Config BuildHandshakeConfig()
        {
            return new EMIHandshake.Config
            {
                LocalCapabilities = LocalCapabilities,
                RequiredCapabilities = RequiredCapabilities,
                GameVersion = GameVersion,
                GameVersionPolicy = GameVersionPolicy,
                GameVersionValidator = GameVersionValidator,
            };
        }

        /// <summary>
        /// Создаёт новый сервер
        /// </summary>
        /// <param name="service">интерфейс подключения</param>
        /// <exception cref="PlatformNotSupportedException">Платформа big-endian не поддерживается</exception>
        public Server(INetworkService service)
        {
            ThrowIfBigEndian();
            Service = service;
            Logger.Log(Messages.InitServer, Service);
        }

        /// <summary>
        /// Проверяет что платформа little-endian. EMI использует native byte order в заголовках и SmartPackager,
        /// поэтому big-endian машины несовместимы по сетевому протоколу.
        /// </summary>
        /// <exception cref="PlatformNotSupportedException">Платформа big-endian не поддерживается</exception>
        private static void ThrowIfBigEndian()
        {
            if (!BitConverter.IsLittleEndian)
                throw new PlatformNotSupportedException(
                    "EMI does not support big-endian platforms. " +
                    "Network protocol headers and SmartPackager serialize data in native (little-endian) byte order.");
        }

        /// <summary>
        /// Запускает сервер
        /// </summary>
        /// <param name="address">локальный адрес прослушивания</param>
        /// <exception cref="AlreadyException">сервер уже запущен</exception>
        public void Start(string address)
        {
            lock (this)
            {
                if (IsRun || _stopping)
                    throw new AlreadyException();
                if (MaxPendingHandshakes < 1) throw new ArgumentOutOfRangeException(nameof(MaxPendingHandshakes));
                PingSend = null;
                Clients = new List<Client>();
                CancellationTokenSource = new CancellationTokenSource();

                // Стратегия обмена ключами: по умолчанию RSA (ключ не идёт открытым текстом).
                // RSA-пара создаётся один раз и живёт всё время работы сервера (клиенты могут её пиннить).
                if (UseEncryption && KeyExchange == null)
                    KeyExchange = Network.RsaKeyExchange.CreateServer();

                LowServer = Service.GetNewServer();
                LowServer.StartServer(address);
                IsRun = true;
                Address = address;
                _accepted = Channel.CreateBounded<Client>(MaxPendingHandshakes);
                var listener = LowServer;
                var writer = _accepted.Writer;
                var token = CancellationTokenSource.Token;
                int limit = MaxPendingHandshakes;
                _ = Task.Run(() => AcceptLoop(listener, writer, limit, token));
                PingProcessStart(token);
            }
            Logger.Log(Messages.ServerStarted);
        }

        /// <summary>
        /// Останавливает сервер
        /// </summary>
        /// <exception cref="AlreadyException">Сервер уже остановлен</exception>
        public void Stop()
        {
            Client[] clients;
            INetworkServer listener;
            CancellationTokenSource cancel;
            lock (this)
            {
                if (!IsRun) throw new AlreadyException();
                _stopping = true;
                IsRun = false;
                cancel = CancellationTokenSource;
                _accepted.Writer.TryComplete();
                clients = Clients.ToArray();
                Clients = null;
                listener = LowServer;
            }
            try
            {
                cancel.Cancel();
                try { listener.StopServer(); }
                finally
                {
                    foreach (var client in clients)
                    {
                        try { client.Disconnect("Server is closed"); }
                        catch (Exception e) { Logger.LogWarning(e.Message); }
                    }
                }
            }
            finally { lock (this) _stopping = false; }
            Logger.Log(Messages.ServerStopped);
        }

        private void PingProcessStart(CancellationToken token)
        {
            Task.Factory.StartNew(async () =>
            {
                Logger.Log(Messages.ServerPingStarted);
                while (!token.IsCancellationRequested)
                {
                    await Task.Delay(PingPollingInterval).ConfigureAwait(false);
                    if (!token.IsCancellationRequested) PingSend?.Invoke();
                }
                Logger.Log(Messages.ServerPingStopped);
            }, TaskCreationOptions.LongRunning);
        }

        /// <summary>
        /// Ожидает подключение игрока
        /// </summary>
        /// <returns>подключённый клиент или null если операция отменена</returns>
        /// <exception cref="Exception">Сервер не был запущен</exception>
        public async Task<Client> Accept()
        {
            ChannelReader<Client> reader;
            lock (this)
            {
                if (!IsRun) throw new InvalidOperationException("Server is not running");
                reader = _accepted.Reader;
            }
            while (await reader.WaitToReadAsync().ConfigureAwait(false))
                if (reader.TryRead(out var client) && client.IsConnect) return client;
            return null;
        }

        private async Task AcceptLoop(INetworkServer listener, ChannelWriter<Client> writer, int limit, CancellationToken token)
        {
            var slots = new SemaphoreSlim(limit);
            try
            {
                while (!token.IsCancellationRequested)
                {
                    await slots.WaitAsync(token).ConfigureAwait(false);
                    var raw = await listener.AcceptClient(token).ConfigureAwait(false);
                    if (raw == null)
                    {
                        slots.Release();
                        if (!token.IsCancellationRequested) await Task.Delay(25, token).ConfigureAwait(false);
                        continue;
                    }
                    string host = HostOf(raw.GetRemoteClientAddress());
                    if (!TryReservePending(host))
                    {
                        slots.Release();
                        try { raw.Disconnect("Too many connections from address"); } catch { }
                        Logger.LogWarning($"Connection from {host} rejected: per-address limit");
                        continue;
                    }
                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
                            if (HandshakeTimeout > TimeSpan.Zero) deadline.CancelAfter(HandshakeTimeout);
                            var peer = await HandshakeClient(raw, host, deadline.Token).ConfigureAwait(false);
                            await writer.WriteAsync(peer, token).ConfigureAwait(false);
                        }
                        catch (Exception e)
                        {
                            raw.Disconnect("Connection setup failed");
                            if (!token.IsCancellationRequested) Logger.LogWarning(e.Message);
                        }
                        finally
                        {
                            ReleaseAddress(_pendingByAddress, host);
                            slots.Release();
                        }
                    });
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { }
            catch (Exception e) { writer.TryComplete(e); }
            finally { writer.TryComplete(); }
        }

        /// <summary>IP-часть адреса вида "ip#port".</summary>
        private static string HostOf(string address)
        {
            if (string.IsNullOrEmpty(address)) return "none";
            int sep = address.LastIndexOf('#');
            return sep > 0 ? address.Substring(0, sep) : address;
        }

        private bool TryReservePending(string host)
        {
            lock (_pendingByAddress)
            {
                _pendingByAddress.TryGetValue(host, out int pending);
                int connected;
                lock (_connectedByAddress) _connectedByAddress.TryGetValue(host, out connected);
                if (MaxPendingHandshakesPerAddress > 0 && pending >= MaxPendingHandshakesPerAddress) return false;
                if (MaxConnectionsPerAddress > 0 && pending + connected >= MaxConnectionsPerAddress) return false;
                _pendingByAddress[host] = pending + 1;
                return true;
            }
        }

        private static void ReleaseAddress(Dictionary<string, int> counters, string host)
        {
            lock (counters)
            {
                if (!counters.TryGetValue(host, out int count)) return;
                if (count <= 1) counters.Remove(host);
                else counters[host] = count - 1;
            }
        }

        private async Task<Client> HandshakeClient(INetworkClient LowClient, string host, CancellationToken token)
        {
            // Подготовка middleware для серверного клиента.
            // ВАЖНО: каждый клиент получает СВОИ экземпляры middleware (AesGcm имеет stateful nonce).
            INetworkClient clientToUse = LowClient;
            if (LowClient is IReceiveSizeLimit limited) limited.MaxPacketSize = MaxPacketAcceptSize;

            if (Middlewares != null && Middlewares.Length > 0)
            {
                // Продвинутый режим: middleware заданы вручную, ключ пользователь координирует сам.
                // Для шаблонов AES согласуются отдельные ключи сессии.
                clientToUse = await MiddlewareNetworkClient.FromManualChain(LowClient, Middlewares, true, token).ConfigureAwait(false);
            }
            else if (UseCompression || (KeyExchange != null && KeyExchange.ProducesKey))
            {
                // Авто-путь: договариваемся о флагах + обмене ключами (ключ НЕ идёт открытым текстом).
                var result = await MiddlewareNetworkClient.PerformServerHandshake(
                    LowClient, UseCompression, KeyExchange, token).ConfigureAwait(false);
                if (result.Error != null)
                {
                    throw new InvalidOperationException(result.Error);
                }
                if (result.Middlewares != null && result.Middlewares.Length > 0)
                    clientToUse = MiddlewareNetworkClient.FromHandshake(LowClient, result.Middlewares);
            }

            // EMI-уровневый handshake: версия протокола + версия игры + возможности.
            // Выполняется на СЫРОМ/обёрнутом клиенте ДО new Client(...), т.к. ctor сразу
            // стартует приёмный цикл (RunProcces). Отказ рвёт соединение с причиной.
            var hs = await EMIHandshake.PerformServer(clientToUse, BuildHandshakeConfig(), token).ConfigureAwait(false);
            Logger.Log(Messages.HandshakeDone, hs.PeerGameVersion, hs.Negotiated);
            Client client;
            lock (this)
            {
                token.ThrowIfCancellationRequested();
                if (!IsRun || CancellationTokenSource.IsCancellationRequested) throw new OperationCanceledException();
                client = new Client(clientToUse, RPC, this, negotiatedCapabilities: hs.Negotiated);
                var list = Clients;
                // Счётчик адреса увеличиваем до подписки: отписка в Disconnected всегда парная.
                lock (_connectedByAddress)
                {
                    _connectedByAddress.TryGetValue(host, out int connected);
                    _connectedByAddress[host] = connected + 1;
                }
                int released = 0;
                void ReleaseOnce()
                {
                    if (Interlocked.Exchange(ref released, 1) == 0) ReleaseAddress(_connectedByAddress, host);
                }
                client.Disconnected += _ =>
                {
                    bool removed;
                    lock (this) removed = list.Remove(client);
                    ReleaseOnce();
                    if (removed) OnClientDisconnect?.Invoke(client);
                };
                if (!client.IsConnect)
                {
                    ReleaseOnce();
                    throw new InvalidOperationException("Client disconnected during setup");
                }
                list.Add(client);
            }
            OnClientConnect?.Invoke(client);
            return client;
        }
    }
}
