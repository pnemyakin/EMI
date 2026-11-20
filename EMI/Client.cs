using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Runtime.CompilerServices;

namespace EMI
{
    using DebugLog;
    using Handshake;
    using MyException;
    using Network;
    using NGC;
    using RPCInternal;
    using System.Diagnostics;

    /// <summary>
    /// Клиент EMI
    /// </summary>
    public class Client : AClient
    {
        /// <summary>
        /// Отвечает за регистрирование удалённых процедур для последующего вызова [локальный - вызов будет произведён только у этого клиента]
        /// </summary>
        public readonly RPC LocalRPC = new();
        /// <summary>
        /// Отвечает за регистрирование удалённых процедур для последующего вызова [глобальный]
        /// </summary>
        public RPC RPC { get; private set; }
        /// <summary>
        /// Подключён ли клиент
        /// </summary>
        public bool IsConnect => MyNetworkClient.IsConnect;
        /// <summary>
        /// Этот клиент на стороне сервера?
        /// </summary>
        public bool IsServerSide => Server != null;

        private TimeSpan _PingPollingInterval = new(0, 0, 0, 15);
        /// <summary>
        /// Частота опроса пинга (устанавливается только на стороне клиента)
        /// </summary>
        public TimeSpan PingPollingInterval
        {
            get
            {
                if (IsServerSide)
                    return Server.PingPollingInterval;
                else
                    return _PingPollingInterval;
            }
            set
            {
                if (IsServerSide)
                    throw new Exception("Only on the client side!");
                else
                    _PingPollingInterval = value;
            }
        }
        /// <summary>
        /// Сколько байт в секунду отправляется
        /// </summary>
        public int SendByteSpeed => MyNetworkClient.SendByteSpeed;
        /// <summary>
        /// Число от 0 до 1 (сколько % байт доставленно) [если 0 то сеть сильно перегружена]
        /// </summary>
        public float DeliveredRate => MyNetworkClient.DeliveredRate;
        /// <summary>
        /// Какие пакеты можно игнорировать при перезгрузке сети
        /// </summary>
        public RandomDropType RandomDrop
        {
            get => MyNetworkClient.RandomDrop;
            set => MyNetworkClient.RandomDrop = value;
        }
        /// <summary>
        /// Ping
        /// </summary>
        public TimeSpan Ping = new TimeSpan(0);
        /// <summary>
        /// Время после которого будет произведено отключение
        /// </summary>
        public TimeSpan PingTimeout = new TimeSpan(0, 1, 0);
        /// <summary>
        /// Вызывается если произошло отключение
        /// </summary>
        public event INetworkClientDisconnected Disconnected;
        /// <summary>
        /// Максимальный размер пакета который может отправить удалённый пользователь за один раз (если размер будет превышен - клиент будет отключен)
        /// </summary>
        public int MaxPacketAcceptSize = 1024 * 1024 * 64; //64 мегабайт
        /// <summary>
        /// Ограничитель частоты RPC-вызовов (null = без ограничений)
        /// </summary>
        private RpcRateLimiter _rateLimiter;
        /// <summary>
        /// Интерфейс отправки/считывания датаграмм
        /// </summary>
        internal INetworkClient MyNetworkClient;
        /// <summary>
        /// Когда приходил прошлый запрос о пинге (для time out)
        /// </summary>
        private DateTime LastPing;
        /// <summary>
        /// Токен вызывающийся при отмене подключения (все операции должны быть отменены)
        /// </summary>
        internal CancellationTokenSource CancellationRun = new CancellationTokenSource();
        internal InputStackBuffer InputStack;
        private readonly static TaskFactory TaskLongFactory = new TaskFactory(TaskCreationOptions.LongRunning, TaskContinuationOptions.None);
        /// <summary>
        /// Ссылка на сервер (если клиент серверный)
        /// </summary>
        private readonly Server Server;
        private readonly INetworkService _service;
        private bool _hasAttemptedConnect;
        private INetworkClientDisconnected _onTransportDisconnect;
        private int _connecting;
        /// <summary>
        /// Логи сервера и клиентов
        /// </summary>
        public readonly Logger Logger;
        /// <summary>
        /// Последний известный адрес (сохраняется даже после отключения, чтобы логи были читаемы).
        /// </summary>
        private string _remoteAddressCache = "none";

        /// <summary>
        /// Возвращает адрес удалённого связанного клиента.
        /// </summary>
        public string RemoteAddress
        {
            get
            {
                if (IsConnect)
                {
                    _remoteAddressCache = MyNetworkClient.GetRemoteClientAddress();
                    return _remoteAddressCache;
                }
                return _remoteAddressCache;
            }
        }

        /// <summary>
        /// Клиент, вызвавший текущий RPC, включая асинхронные продолжения.
        /// </summary>
        public static Client CurrentCaller
        {
            get => Caller.Value;
            set => Caller.Value = value;
        }
        private static readonly AsyncLocal<Client> Caller = new AsyncLocal<Client>();

        /// <summary>
        /// Middleware цепочка (null = отключено, нулевой overhead)
        /// </summary>
        private IPacketMiddleware[] _middlewares;

        /// <summary>
        /// Включить AES-256-GCM шифрование. Ключ согласуется при Connect() через <see cref="KeyExchange"/>
        /// (по умолчанию RSA key-transport) и НЕ передаётся открытым текстом. Устанавливать ДО Connect().
        /// </summary>
        public bool UseEncryption { get; set; }

        /// <summary>
        /// Включить LZ4 сжатие.
        /// Устанавливать ДО Connect().
        /// </summary>
        public bool UseCompression { get; set; }

        /// <summary>
        /// Стратегия согласования ключа шифрования (должна соответствовать ступени сервера).
        /// Если <see cref="UseEncryption"/>=true и здесь null — при Connect() создаётся
        /// <see cref="Network.RsaKeyExchange.CreateClient()"/> (уровень 2: доверяет ключу из handshake,
        /// защита от прослушки, НЕ от MITM). Для защиты от MITM — <see cref="Network.RsaKeyExchange.CreateClientPinned"/>
        /// с публичным ключом сервера; для PSK — <see cref="Network.PreSharedKeyExchange"/>.
        /// </summary>
        public IKeyExchange KeyExchange { get; set; }

        /// <summary>
        /// Версия ИГРЫ этой стороны (приходит извне от приложения), согласуется в EMI-handshake
        /// отдельно от версии библиотеки. Проверяется согласно <see cref="GameVersionPolicy"/>.
        /// Устанавливать ДО Connect(). На серверном клиенте берётся из <see cref="EMI.Server"/>.
        /// </summary>
        public string GameVersion { get; set; }

        /// <summary>
        /// Правило проверки версии игры пира (по умолчанию <see cref="Handshake.GameVersionPolicy.Disabled"/>
        /// — версия игры не проверяется). Устанавливать ДО Connect().
        /// </summary>
        public GameVersionPolicy GameVersionPolicy { get; set; } = GameVersionPolicy.Disabled;

        /// <summary>
        /// Пользовательский решатель совместимости версий игры (для <see cref="Handshake.GameVersionPolicy.Custom"/>).
        /// </summary>
        public GameVersionValidator GameVersionValidator { get; set; }

        /// <summary>
        /// Возможности EMI, согласованные в handshake (пересечение с пиром). Действительно после Connect().
        /// </summary>
        public EMICapabilities NegotiatedCapabilities { get; private set; }

        /// <summary>
        /// Возможности, которые поддерживает эта сторона (для согласования). База — <see cref="EMICapabilities.None"/>;
        /// бит <see cref="EMICapabilities.OrderedRpc"/> добавляется при включённой очерёдности (информативно).
        /// </summary>
        internal EMICapabilities LocalCapabilities =>
            IsOrderingConfigured ? EMICapabilities.OrderedRpc : EMICapabilities.None;

        /// <summary>
        /// Возможности, которые ОБЯЗАН поддерживать пир (иначе handshake отклоняется). База — None.
        /// Очерёдность НЕ делаем required: версия протокола сверяется на равенство, значит пир той же
        /// версии всегда понимает RPC_Ordered; упорядочивание — свойство отправителя.
        /// </summary>
        internal EMICapabilities RequiredCapabilities => EMICapabilities.None;

        /// <summary>
        /// Глобальный режим очерёдности: если true, ВСЕ guaranteed-вызовы (кроме forwarding/return)
        /// отправляются упорядоченно по общему каналу 0. Точечную очерёдность для отдельных методов
        /// задавайте через <see cref="SetOrderedChannel"/>. По умолчанию включено.
        /// Устанавливать до отправки вызовов.
        /// </summary>
        public bool OrderedGuaranteed { get; set; } = true;

        /// <summary>Канал для глобального режима <see cref="OrderedGuaranteed"/>.</summary>
        internal const byte GlobalOrderedChannel = 0;

        /// <summary>Метод → канал очерёдности (точечный режим). null пока не задан ни один.</summary>
        private ConcurrentDictionary<long, byte> _orderedMethods;
        /// <summary>Счётчики seq отправителя по каналам (индекс = channel 0..255). Лениво.</summary>
        private int[] _sendSeq;
        /// <summary>Reorder-буферы приёма по каналам. Лениво, только для реально используемых каналов.</summary>
        private ConcurrentDictionary<byte, Ordering.ReorderBuffer> _reorderBuffers;

        /// <summary>Есть ли хоть какая-то настроенная очерёдность (глобальная или точечная).</summary>
        internal bool IsOrderingConfigured => OrderedGuaranteed || _orderedMethods != null;

        /// <summary>
        /// Включает строгую очерёдность для конкретного метода (по его ID) на заданном канале.
        /// Методы одного канала упорядочиваются относительно друг друга; разные каналы независимы.
        /// Действует на исходящие guaranteed-вызовы этого метода.
        /// </summary>
        /// <param name="methodId">ID метода (см. <see cref="Indicators.AIndicator.ID"/>)</param>
        /// <param name="channel">номер канала очерёдности (0..255)</param>
        public void SetOrderedChannel(long methodId, byte channel)
        {
            var map = _orderedMethods ?? Interlocked.CompareExchange(ref _orderedMethods, new ConcurrentDictionary<long, byte>(), null) ?? _orderedMethods;
            map[methodId] = channel;
        }

        /// <inheritdoc/>
        internal override bool TryGetOrderedChannel(long methodId, bool guaranteed, out byte channel)
        {
            // Точечный режим приоритетнее глобального.
            var map = _orderedMethods;
            if (map != null && map.TryGetValue(methodId, out channel))
                return true;
            if (OrderedGuaranteed)
            {
                channel = GlobalOrderedChannel;
                return true;
            }
            channel = 0;
            return false;
        }

        /// <inheritdoc/>
        internal override short NextOrderedSeq(byte channel)
        {
            var arr = _sendSeq;
            if (arr == null)
                arr = System.Threading.Interlocked.CompareExchange(ref _sendSeq, new int[256], null) ?? _sendSeq;
            // Канал начинается с seq 0 (протокольный инвариант — приёмник ждёт 0 без угадывания).
            // seq монотонно растёт и заворачивается по модулю 2^16 (каст в short — wrap RFC 1982).
            return (short)(System.Threading.Interlocked.Increment(ref arr[channel]) - 1);
        }

        /// <summary>
        /// Маршрутизирует упорядоченный пакет в reorder-буфер его канала (создаётся лениво).
        /// Владение <paramref name="handle"/> переходит буферу.
        /// </summary>
        private void AcceptOrdered(byte channel, short seq, InputStackBuffer.Handle handle)
        {
            var buffers = _reorderBuffers;
            if (buffers == null)
                buffers = System.Threading.Interlocked.CompareExchange(
                    ref _reorderBuffers, new ConcurrentDictionary<byte, Ordering.ReorderBuffer>(), null) ?? _reorderBuffers;

            var buffer = buffers.GetOrAdd(channel, ch => new Ordering.ReorderBuffer(
                ch,
                // release: упорядоченный пакет уходит в общий RPC-путь (диспетчер исполнит на нужном потоке).
                h => DispatchRPCRun(false, h, CancellationRun.Token, ordered: true),
                // overflow/stall: разрыв соединения с причиной.
                reason =>
                {
                    Logger.Log(this, Messages.OrderedWindowExceeded, reason);
                    MyNetworkClient.Disconnect(reason);
                }));

            buffer.Accept(seq, handle);
        }

        /// <summary>
        /// Таймаут EMI-handshake при Connect()/Accept(). По истечении — отказ с
        /// <see cref="HandshakeRejectReason.Timeout"/>. Устанавливать ДО Connect().
        /// </summary>
        public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(15);

        /// <summary>
        /// Стратегия исполнения входящих RPC-обработчиков (на каком потоке и в каком порядке).
        /// По умолчанию <see cref="ThreadPoolDispatcher"/> (пул потоков, параллельно — как раньше).
        /// Для Unity/движков задайте <see cref="PumpDispatcher"/> или <see cref="SynchronizationContextDispatcher"/>.
        /// На серверном клиенте наследуется от <see cref="Server.Dispatcher"/>. Никогда не null.
        /// </summary>
        public IRpcDispatcher Dispatcher
        {
            get => _dispatcher;
            set => _dispatcher = value ?? throw new ArgumentNullException(nameof(value));
        }
        private readonly TaskFactory _orderedWorker = new TaskFactory(
            new ConcurrentExclusiveSchedulerPair(TaskScheduler.Default, 1).ExclusiveScheduler);
        private IRpcDispatcher _dispatcher = ThreadPoolDispatcher.Instance;

        /// <summary>
        /// Инициализирует клиента но не подключает к серверу
        /// </summary>
        /// <param name="network">интерфейс подключения</param>
        /// <exception cref="PlatformNotSupportedException">Платформа big-endian не поддерживается</exception>
        public Client(INetworkService network)
        {
            ThrowIfBigEndian();
            Logger = new Logger();
            _service = network;
            MyNetworkClient = network.GetNewClient();
            RPC = LocalRPC;
            Init();

            Logger.Log(this, Messages.InitClientSide, network);
        }

        /// <summary>
        /// Устанавливает цепочку middleware (сжатие, шифрование) вручную.
        /// Вызывать ДО Connect(). Порядок: compress → encrypt.
        /// Передать null или пустой массив для отключения.
        /// Если используете UseEncryption/UseCompression — вызывать не нужно.
        /// </summary>
        /// <param name="middlewares">Цепочка middleware для обработки пакетов</param>
        public void UseMiddleware(params IPacketMiddleware[] middlewares)
        {
            if (IsConnect)
                throw new InvalidOperationException("Cannot change middleware while connected");
            _middlewares = middlewares != null && middlewares.Length > 0 ? middlewares : null;
        }

        /// <summary>
        /// Для сосздания клиента на стороне сервера
        /// </summary>
        /// <param name="network"></param>
        /// <param name="rpc"></param>
        /// <param name="server"></param>
        /// <param name="middlewares">Middleware цепочка от сервера (null = без middleware)</param>
        /// <param name="negotiatedCapabilities">возможности, согласованные в EMI-handshake (пересечение с пиром)</param>
        internal Client(INetworkClient network, RPC rpc, Server server, IPacketMiddleware[] middlewares = null,
            EMICapabilities negotiatedCapabilities = EMICapabilities.None)
        {
            Logger = server.Logger;
            _middlewares = middlewares;
            if (_middlewares != null && _middlewares.Length > 0)
                MyNetworkClient = new MiddlewareNetworkClient(network, _middlewares);
            else
                MyNetworkClient = network;
            RPC = rpc;
            Server = server;
            NegotiatedCapabilities = negotiatedCapabilities; // согласовано в Server.Accept до старта приёма
            _dispatcher = server.Dispatcher; // наследуем стратегию исполнения RPC от сервера

            // Инициализация rate limiter из конфигурации сервера
            if (server.RateLimit != null)
                _rateLimiter = new RpcRateLimiter(server.RateLimit);

            MaxPacketAcceptSize = server.MaxPacketAcceptSize;
            RandomDrop = server.RandomDrop;
            PingTimeout = server.PingTimeout;
            Init();
            RunProcces();

            Logger.Log(this, Messages.InitServerSide, network);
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
        /// Для инициализации клиента
        /// </summary>
        private void Init()
        {
            InputStack = new InputStackBuffer(64, 134217728);
            RPCReturn = new ConcurrentDictionary<int, RCWaitHandle>();
            var run = CancellationRun;
            _onTransportDisconnect = error =>
            {
                if (ReferenceEquals(run, CancellationRun)) LowDisconnect(error);
            };
            MyNetworkClient.Disconnected += _onTransportDisconnect;
        }

        /// <summary>
        /// Подключиться к серверу
        /// </summary>
        /// <param name="address">адрес сервера</param>
        /// <param name="token">токен отмены задачи</param>
        /// <returns>было ли произведено подключение</returns>
        public async Task<bool> Connect(string address, CancellationToken token)
        {
            if (Interlocked.Exchange(ref _connecting, 1) != 0) throw new AlreadyException("Connect in progress");
            try { return await ConnectCore(address, token).ConfigureAwait(false); }
            finally { Volatile.Write(ref _connecting, 0); }
        }

        private async Task<bool> ConnectCore(string address, CancellationToken token)
        {
            Logger.Log(this, Messages.ConnectBegin, IsConnect, IsServerSide);

            if (IsConnect)
            {
                Logger.Log(this, Messages.AlreadyRunning);
                throw new AlreadyException(Messages.AlreadyRunning.Message);
            }
            if (IsServerSide)
            {
                Logger.Log(this, Messages.PossibleReconnect);
                throw new Exception(Messages.PossibleReconnect.Message);
            }

            if (_hasAttemptedConnect)
            {
                DoCancellationRun();
                MyNetworkClient.Disconnected -= _onTransportDisconnect;
                CancellationRun = new CancellationTokenSource();
                MyNetworkClient = _service.GetNewClient();
                Init();
            }
            _hasAttemptedConnect = true;

            // Авто-путь: если шифрование включено, а стратегия не задана — RSA уровня 2
            // (доверяет ключу из handshake: защита от прослушки, не от MITM).
            if (_middlewares == null && UseEncryption && KeyExchange == null)
                KeyExchange = Network.RsaKeyExchange.CreateClient();

            if (MyNetworkClient is IReceiveSizeLimit limited) limited.MaxPacketSize = MaxPacketAcceptSize;
            var status = await MyNetworkClient.Connect(address, token).ConfigureAwait(false);


            Logger.Log(this, Messages.ConnectStatus, status);

            if (token.IsCancellationRequested && status == true)
            {
                Logger.Log(this, Messages.ConnectCanceled);
                MyNetworkClient.Disconnect(Messages.ConnectCanceled.Message);
                DoCancellationRun();

                Logger.Log(this, Messages.ConnectUnsuccessful);
                return false;
            }

            if (status == true)
            {
                using var hsCts = CancellationTokenSource.CreateLinkedTokenSource(token);
                if (HandshakeTimeout > TimeSpan.Zero) hsCts.CancelAfter(HandshakeTimeout);
                try
                {
                    // Ручная цепочка может содержать шаблон AES с общим секретом.
                    if (_middlewares != null && _middlewares.Length > 0)
                    {
                        MyNetworkClient = await MiddlewareNetworkClient.FromManualChain(MyNetworkClient, _middlewares, false, hsCts.Token).ConfigureAwait(false);
                    }
                    // Авто-путь: договариваемся о флагах + обмене ключами.
                    else if (UseCompression || (KeyExchange != null && KeyExchange.ProducesKey))
                    {
                        var middleware = await MiddlewareNetworkClient.PerformClientHandshake(
                            MyNetworkClient, UseCompression, KeyExchange, hsCts.Token).ConfigureAwait(false);

                        if (middleware.Error != null)
                        {
                            Logger.Log(this, Messages.ConnectCanceled);
                            MyNetworkClient.Disconnect("Middleware handshake rejected");
                            DoCancellationRun();
                            throw new InvalidOperationException(middleware.Error);
                        }

                        if (middleware.Middlewares != null && middleware.Middlewares.Length > 0)
                        {
                            MyNetworkClient = MiddlewareNetworkClient.FromHandshake(MyNetworkClient, middleware.Middlewares);
                        }
                    }

                    // EMI-уровневый handshake: версия протокола + версия игры + возможности.
                    // Безусловный (в т.ч. без middleware) — идёт поверх согласованной цепочки, до RPC.
                    var result = await EMIHandshake.PerformClient(
                        MyNetworkClient, BuildHandshakeConfig(), hsCts.Token).ConfigureAwait(false);
                    NegotiatedCapabilities = result.Negotiated;
                    Logger.Log(this, Messages.HandshakeDone, result.PeerGameVersion, result.Negotiated);
                }
                catch (OperationCanceledException) when (!token.IsCancellationRequested)
                {
                    MyNetworkClient.Disconnect("EMI handshake timeout");
                    DoCancellationRun();
                    throw new EMIHandshakeException(HandshakeRejectReason.Timeout, "EMI handshake timed out");
                }
                catch (Exception)
                {
                    MyNetworkClient.Disconnect("EMI handshake rejected");
                    DoCancellationRun();
                    throw;
                }

                RunProcces();
                Logger.Log(this, Messages.ConnectDone);
                return true;
            }
            else
            {
                Logger.Log(this, Messages.ConnectUnsuccessful);
                return false;
            }
        }

        /// <summary>
        /// Собирает конфигурацию EMI-handshake из свойств клиента.
        /// </summary>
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

        private readonly ConcurrentQueue<(INGCArray Data, bool Guaranteed, int Size)> _forwardQueue = new ConcurrentQueue<(INGCArray, bool, int)>();
        private long _forwardQueuedBytes;
        private int _forwardPumping;

        /// <summary>
        /// [Сервер] Предел байт в очереди пересылки (RPC Forwarding) к этому клиенту.
        /// При переполнении негарантированные сообщения отбрасываются, а на гарантированном
        /// клиент отключается: он не успевает принимать, а терять гарантированное нельзя.
        /// </summary>
        public long MaxForwardQueueBytes { get; set; } = 16L * 1024 * 1024;

        /// <summary>Ставит пересылаемое сообщение в очередь отправки этому клиенту (порядок сохраняется).</summary>
        internal void EnqueueForward(byte[] source, int offset, int length, bool guaranteed)
        {
            if (!IsConnect) return;
            int size = length + 1;
            if (Interlocked.Add(ref _forwardQueuedBytes, size) > MaxForwardQueueBytes)
            {
                Interlocked.Add(ref _forwardQueuedBytes, -size);
                if (guaranteed) Disconnect("Forwarding queue overflow");
                return;
            }
            var data = new NGCArray(size);
            data.Bytes[0] = (byte)PacketType.RPC_Simple;
            Buffer.BlockCopy(source, offset, data.Bytes, 1, length);
            _forwardQueue.Enqueue((data, guaranteed, size));
            if (Interlocked.CompareExchange(ref _forwardPumping, 1, 0) == 0)
                _ = Task.Run(PumpForward);
        }

        private async Task PumpForward()
        {
            while (true)
            {
                while (_forwardQueue.TryDequeue(out var item))
                {
                    try
                    {
                        if (IsConnect)
                            await MyNetworkClient.Send(item.Data, item.Guaranteed, CancellationRun.Token).ConfigureAwait(false);
                    }
                    catch (Exception e)
                    {
                        if (IsConnect) Logger.LogWarning("Forwarding send failed: " + e.Message);
                    }
                    finally
                    {
                        Interlocked.Add(ref _forwardQueuedBytes, -item.Size);
                        item.Data.Dispose();
                    }
                }
                Volatile.Write(ref _forwardPumping, 0);
                // Кто-то мог поставить сообщение между последним TryDequeue и сбросом флага.
                if (_forwardQueue.IsEmpty || Interlocked.CompareExchange(ref _forwardPumping, 1, 0) != 0) return;
            }
        }

        /// <summary>
        /// Закрывает соединение
        /// </summary>
        /// <param name="user_error">что сообщить клиенту при отключении</param>
        public void Disconnect(string user_error = "unknown")
        {
            Logger.Log(this, Messages.ClientDisconnect, user_error);

            if (!IsConnect)
            {
                Logger.Log(this, Messages.AlreadyDisconnected);
                return;
            }
            MyNetworkClient.Disconnect(user_error);
        }

        /// <summary>
        /// Вызвать при внутренем отключение
        /// </summary>
        /// <param name="error"></param>
        private void LowDisconnect(string error)
        {
            Logger.Log(this, Messages.LowDisconnectError, error);
            DoCancellationRun();
            Disconnected?.Invoke(error);
        }

        /// <summary>
        /// Отменить работу клиента
        /// </summary>
        private void DoCancellationRun()
        {
            CancellationRun.Cancel();
            var buffers = Interlocked.Exchange(ref _reorderBuffers, null);
            if (buffers != null)
                foreach (var buffer in buffers.Values) buffer.Clear();
            _sendSeq = null;
        }

        /// <summary>
        /// Запускает все необходимые потоки
        /// </summary>
        private void RunProcces()
        {
            var token = CancellationRun.Token;
            var transport = MyNetworkClient;
            var input = InputStack;
            _ = Task.Run(() => RunProcessAccept(transport, input, token));
            RunProccesPing(token);
        }

        /// <summary>
        /// Отвечает за отправку пинга + за отключение по ping timeout
        /// </summary>
        /// <param name="token">токен отмены</param>
        private void RunProccesPing(CancellationToken token)
        {
            TaskLongFactory.StartNew(async () =>
            {
                Logger.Log(this, Messages.PingStart);
                LastPing = TickTime.Now;
                const int size = DPack.sizeof_DPing + 1;
                var array = new EasyArray(size);
                array.Bytes[0] = (byte)PacketType.Ping_Send;

                void pingTask()
                {
                    try
                    {
                        if (TickTime.Now - LastPing > PingTimeout)
                        {
                            var ping = (TickTime.Now - LastPing).TotalMilliseconds;
                            Logger.Log(this, Messages.PingTimeout, ping);
                            MyNetworkClient.Disconnect(Messages.PingTimeout.Format(ping));

                            if (IsServerSide)
                                lock (Server)
                                    Server.PingSend -= pingTask;
                            return;
                        }
                        else
                        {
                            DPack.DPing.PackUP(array.Bytes, 1, TickTime.Now);
                            _ = MyNetworkClient.Send(array, true, token);
                        }
                    }
                    catch (Exception e)
                    {
                        Logger.Log(this, Messages.PingError, e.ToString());

                        MyNetworkClient.Disconnect("Ping failed");
                        if (IsServerSide)
                            lock (Server)
                                Server.PingSend -= pingTask;
                        return;
                    }
                }

                if (IsServerSide)
                {
                    lock (Server)
                    {
                        if (token.IsCancellationRequested) return;
                        Server.PingSend += pingTask;
                    }
                    token.Register(() => { lock (Server) Server.PingSend -= pingTask; });
                }
                else
                {
                    while (!token.IsCancellationRequested)
                    {
                        await Task.Delay(_PingPollingInterval).ConfigureAwait(false);
                        if (!token.IsCancellationRequested) pingTask();
                    }
                    Logger.Log(this, Messages.PingStopped);
                }
            });
        }

        /// <summary>
        /// Основной процесс обработки входящих пакетов
        /// </summary>
        /// <param name="transport">Транспорт этой сессии.</param>
        /// <param name="input">Бюджет входящих буферов этой сессии.</param>
        /// <param name="token"></param>
        /// <returns></returns>
        private async Task RunProcessAccept(INetworkClient transport, InputStackBuffer input, CancellationToken token)
        {
            Logger.Log(this, Messages.AcceptStart);

            try
            {
                while (!token.IsCancellationRequested)
                {
                    var packet = await transport.AcceptPacket(MaxPacketAcceptSize, token).ConfigureAwait(false);
                    if (packet.IsEmpty())
                    {
                        packet?.Dispose();
                        if (!token.IsCancellationRequested) transport.Disconnect("Connection closed");
                        break;
                    }

                    var handle = await input.Retain(packet, token).ConfigureAwait(false);
                    await ProccesAccept(handle, token).ConfigureAwait(false);
                }
                Logger.Log(this, Messages.AcceptStopped);
            }
            catch (Exception e)
            {
                if (token.IsCancellationRequested) return;
                Logger.Log(this, Messages.AcceptPacketError, e.ToString());
                transport.Disconnect("Receive failed");
            }
        }

        /// <summary>
        /// Процесс обработки пакета
        /// </summary>
        /// <param name="token">токен отмены</param>
        /// <returns></returns>
        /// <param name="ArrayHandle">Входной пакет.</param>
        private async Task ProccesAccept(InputStackBuffer.Handle ArrayHandle, CancellationToken token)
        {
            bool handleTransferred = false;
            try
            {
                if (token.IsCancellationRequested || ArrayHandle.Buffer.IsEmpty())
                    return;
                var array = ArrayHandle.Buffer;
                if ((uint)array.Offset >= (uint)array.Length) throw new InvalidOperationException("Missing EMI packet type");
                PacketType packetType = (PacketType)array.Bytes[array.Offset];
                //Debug.WriteLine("accept => " + packetType);
                array.Offset += 1;
                // Rate limiting (только для RPC-пакетов, пинг не ограничивается)
                if (_rateLimiter != null && IsRpcPacket(packetType))
                {
                    var rlResult = _rateLimiter.TryConsume();
                    if (rlResult == RateLimitResult.Kick)
                    {
                        Logger.Log(this, Messages.RateLimitKick, _rateLimiter.SoftDropCount);
                        MyNetworkClient.Disconnect(Messages.RateLimitKick.Format(_rateLimiter.SoftDropCount));
                        return;
                    }
                    if (rlResult == RateLimitResult.SoftDrop)
                    {
                        if (packetType == PacketType.RPC_Ordered)
                        {
                            DPack.DOrderHeader.UnPack(array.Bytes.AsSpan(array.Offset, array.Length - array.Offset), out var channel, out var seq);
                            AcceptOrdered(channel, seq, default);
                        }
                        Logger.Log(this, Messages.RateLimitSoftDrop, _rateLimiter.SoftDropCount);
                        return;
                    }
                }

                // Любой входящий пакет подтверждает что соединение живо
                LastPing = TickTime.Now;

                switch (packetType)
                {
                    case PacketType.Ping_Send:
                        if (array.Length - array.Offset != DPack.sizeof_DPing) throw new InvalidOperationException("Invalid ping size");
                        array.Bytes[array.Offset - 1] = (byte)PacketType.Ping_Receive;
                        array.Offset--;
                        await MyNetworkClient.Send(array, true, token).ConfigureAwait(false);
                        break;
                    case PacketType.Ping_Receive:
                        DPack.DPing.UnPack(array.Bytes.AsSpan(array.Offset, array.Length - array.Offset), out var time);
                        Ping = TickTime.Now - time;
                        break;
                    case PacketType.RPC_Simple:
                        {
                            // Владение хендлом уходит в диспетчер: Invoke исполнится на выбранном
                            // потоке, хендл освободится после него. Здесь finally его не трогает.
                            DispatchRPCRun(false, ArrayHandle, token);
                            handleTransferred = true;
                        }
                        break;
                    case PacketType.RPC_Return:
                        {
                            DispatchRPCRun(true, ArrayHandle, token);
                            handleTransferred = true;
                        }
                        break;
                    case PacketType.RPC_Ordered:
                        {
                            // Снимаем упорядочивающую часть заголовка (channel+seq); methodId прочитает
                            // DispatchRPCRun уже из reorder-буфера. Владение хендлом уходит в буфер.
                            DPack.DOrderHeader.UnPack(array.Bytes.AsSpan(array.Offset, array.Length - array.Offset), out var orderChannel, out var seq);
                            array.Offset += DPack.sizeof_DOrderHeader;
                            if (array.Length - array.Offset < DPack.sizeof_DRPC) throw new InvalidOperationException("Incomplete ordered RPC header");
                            AcceptOrdered(orderChannel, seq, ArrayHandle);
                            handleTransferred = true;
                        }
                        break;
                    case PacketType.RPC_Returned:
                    case PacketType.RPC_Failed:
                        CompleteReturn(array, packetType == PacketType.RPC_Failed);
                        break;
                    case PacketType.RPC_Forwarding:
                        if (!IsServerSide)
                        {
                            Logger.Log(this, Messages.BadPacketTypeForwarding);
                            MyNetworkClient.Disconnect(Messages.BadPacketTypeForwarding.Message);
                        }
                        else
                        {
                            //*при RPC_Forwarding отправляется сообщение на сервер содержащие флаг - гарантированное ли было сообщение, а после она рассылается как обычное сообщение*//
                            DPack.DForwarding.UnPack(array.Bytes.AsSpan(array.Offset, array.Length - array.Offset), out var guarant, out var id);
                            array.Offset++;
                            var forwardingInfo = RPC.TryGetRegisteredForwarding(id);

                            if (forwardingInfo == null)
                            {
                                forwardingInfo = LocalRPC.TryGetRegisteredForwarding(id);
                            }

                            if (forwardingInfo != null)
                            {
                                // Не ждём отправку: у каждого получателя своя очередь, иначе один медленный
                                // получатель останавливал бы приём от отправителя.
                                var clients = forwardingInfo(this);
                                int payload = array.Length - array.Offset;
                                for (int i = 0; i < clients.Length; i++)
                                    clients[i]?.EnqueueForward(array.Bytes, array.Offset, payload, guarant);
                            }
                            else
                            {
                                Logger.Log(this, Messages.NotFoundForwarding);
                            }
                        }
                        break;
                    default:
                        Logger.Log(this, Messages.BadPacketType);
                        MyNetworkClient.Disconnect(Messages.BadPacketType.Message);
                        break;
                }
            }
            finally
            {
                if (!handleTransferred)
                    ArrayHandle.Dispose();
            }
        }

        /// <summary>
        /// Разбирает заголовок RPC-пакета на сетевом потоке, ищет метод, и передаёт САМ ВЫЗОВ
        /// обработчика в <see cref="Dispatcher"/> (там он исполнится на нужном потоке).
        /// Владелец <paramref name="handle"/> — этот метод: буфер освобождается после Invoke.
        /// Отправка ответа (RPC_Returned) идёт fire-and-forget на сетевом потоке, чтобы не
        /// блокировать поток диспетчера (например, main-поток Unity) на сетевом I/O.
        /// </summary>
        /// <param name="needReturn">true для RPC_Return (нужно отправить результат)</param>
        /// <param name="handle">хендл входного буфера; владение переходит сюда</param>
        /// <param name="token">токен отмены</param>
        /// <param name="ordered">Preserve handler start order on the default dispatcher.</param>
        private void DispatchRPCRun(bool needReturn, InputStackBuffer.Handle handle, CancellationToken token, bool ordered = false)
        {
            var array = handle.Buffer;
            long methodId;
            int callId = 0;
            if (needReturn)
            {
                DPack.DRPCReturn.UnPack(array.Bytes.AsSpan(array.Offset, array.Length - array.Offset), out methodId, out callId);
                array.Offset += DPack.sizeof_DRPCReturn;
            }
            else
            {
                DPack.DRPC.UnPack(array.Bytes.AsSpan(array.Offset, array.Length - array.Offset), out methodId);
                array.Offset += sizeof(long);
            }

            var funcs = RPC.TryGetRegisteredMethod(methodId) ?? LocalRPC.TryGetRegisteredMethod(methodId);
            if (funcs == null)
            {
                // Незарегистрированный метод — дальше диспетчер не гоняем, буфер освобождаем сразу.
                handle.Dispose();
                if (needReturn) _ = SendReturn(FailureResponse(callId), token);
                string methodInfo = RPC.GetMethodInfo(methodId);
                Logger.Log(this, Messages.RPCNotFound, methodId, methodInfo);
#if DEBUG
                Logger.Log(this, Messages.RPCRegisteredList, RPC.GetRegisteredMethodsList());
                if (RPC != LocalRPC)
                    Logger.Log(this, Messages.RPCRegisteredListLocal, LocalRPC.GetRegisteredMethodsList());
#endif
                return;
            }

            int capturedCallId = callId;
            // Диспетчеризуем async-единицу работы. Для sync-хендлеров ValueTask завершён синхронно
            // (сквозной проход без приостановки); для async-хендлеров продолжение вернётся туда,
            // куда его направит SynchronizationContext активного диспетчера (см. PumpDispatcher).
            void Invoke() => _ = InvokeAndRespond(funcs, array, handle, needReturn, capturedCallId, token);
            if (_dispatcher is PumpDispatcher pump) pump.Post(Invoke, handle.Dispose);
            else if (ordered && _dispatcher is ThreadPoolDispatcher)
                _orderedWorker.StartNew(Invoke);
            else _dispatcher.Post(Invoke);
        }

        /// <summary>
        /// Исполняет RPC-хендлер (возможно асинхронный) и, если нужен ответ, пакует и отправляет его.
        /// Входной буфер (<paramref name="handle"/>) удерживается до завершения хендлера и упаковки —
        /// это безопасно и для async-хендлеров, и для возвратов, алиасящих входной буфер (RawBuffer).
        /// Отправка ответа вынесена на сетевой поток, чтобы поток диспетчера не ждал сетевой I/O.
        /// </summary>
        private async Task InvokeAndRespond(
            RPC.MicroFunc funcs, INGCArray array, InputStackBuffer.Handle handle,
            bool needReturn, int callId, CancellationToken token)
        {
            var previousCaller = CurrentCaller;
            INGCArray sendArray = null;
            try
            {
                if (token.IsCancellationRequested) return;
                CurrentCaller = this; // серверные хендлеры видят вызвавшего клиента
                IRPCReturn @return = await funcs.Invoke(array).ConfigureAwait(true);

                if (needReturn)
                {
                    const int bsize = DPack.sizeof_DRPCReturned + 1;
                    int size = bsize + (@return?.PackSize ?? 0);
                    sendArray = new NGCArray(size);
                    sendArray.Bytes[0] = (byte)PacketType.RPC_Returned;
                    DPack.DRPCReturned.PackUP(sendArray.Bytes, 1, callId);
                    if (@return != null)
                    {
                        sendArray.Offset += bsize;
                        @return.PackUp(sendArray);
                        sendArray.Offset = 0; // курсор записи → начало данных
                    }
                }
            }
            catch (Exception e)
            {
                // Ошибка распаковки/обработки не должна ронять приёмный цикл или глушиться пулом.
                Logger.Log(this, Messages.AcceptPacketError, e.ToString());
                sendArray?.Dispose();
                sendArray = needReturn ? FailureResponse(callId) : null;
            }
            finally
            {
                CurrentCaller = previousCaller;
                handle.Dispose(); // входной буфер после Invoke + упаковки больше не нужен
            }

            if (sendArray != null)
                await SendReturn(sendArray, token).ConfigureAwait(false);
        }

        /// <summary>
        /// Отправляет уже упакованный ответ RPC_Returned. Вынесено из потока диспетчера,
        /// чтобы пользовательский поток (main-поток движка) не ждал сетевой I/O.
        /// </summary>
        private async Task SendReturn(INGCArray sendArray, CancellationToken token)
        {
            try
            {
                token.ThrowIfCancellationRequested();
                await MyNetworkClient.Send(sendArray, true, token).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                Logger.Log(this, Messages.AcceptPacketError, e.ToString());
            }
            finally
            {
                sendArray.Dispose();
            }
        }

        /// <summary>
        /// Проверяет, является ли тип пакета RPC-вызовом (подлежит rate limiting).
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool IsRpcPacket(PacketType type)
        {
            return type == PacketType.RPC_Simple
                || type == PacketType.RPC_Return
                || type == PacketType.RPC_Forwarding
                || type == PacketType.RPC_Ordered
                || type == PacketType.RPC_Returned
                || type == PacketType.RPC_Failed;
        }

        /// <summary>
        /// Обёртка отправки пакета
        /// </summary>
        /// <param name="array"></param>
        /// <param name="guaranteed"></param>
        /// <param name="token"></param>
        /// <returns></returns>
        /// <exception cref="NotImplementedException"></exception>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal override async Task Send(INGCArray array, bool guaranteed, CancellationToken token)
        {
            await MyNetworkClient.Send(array, guaranteed, token).ConfigureAwait(false);
        }
    }
}