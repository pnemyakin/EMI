# Руководство по использованию

## Подключение библиотеки

EMI собирается под `netstandard2.1`. Добавьте ссылку на проект `EMI` и один из транспортных модулей:

```xml
<ProjectReference Include="..\EMI\EMI.csproj" />
<ProjectReference Include="..\EMI.NetTCPV3\EMI.NetTCPV3.csproj" />
```

Для UDP v2 подключите проект `EMI.NetUDPv2` и используйте `NetUDPv2Service.Service` из пространства имён `EMI.NetUDPv2`.

## Создание сервера

```csharp
using EMI;
using EMI.Network.NetTCPV3;

var server = new Server(NetTCPV3Service.Service);
server.Start("127.0.0.1#9000");

while (server.IsRun)
{
    Client client = await server.Accept();
    Console.WriteLine($"Подключён: {client.RemoteAddress}");
}
```

NetTCPV3 и NetUDPv2 принимают адреса в формате `IP#порт`. Для локального подключения используйте `127.0.0.1#9000` по IPv4 или `::1#9000` по IPv6. Для прослушивания всех IPv4-интерфейсов укажите `any#9000`, для IPv6 — `ipv6any#9000`. Для одновременного приёма IPv4 и IPv6 на одном порту запустите сервер с адресом `dualany#9000`. Этот режим требует поддержки IPv6 в ОС. Клиент указывает конкретный адрес сервера, например `192.0.2.42#9000` или `2001:db8::42#9000`.

Остановка сервера:

```csharp
server.Stop();
```

## Создание клиента

```csharp
using EMI;
using EMI.Network.NetTCPV3;

var client = new Client(NetTCPV3Service.Service);
bool connected = await client.Connect("127.0.0.1#9000", CancellationToken.None);

if (connected)
{
    Console.WriteLine("Подключено");
}
```

Отключение:

```csharp
client.Disconnect("причина");
```

Событие отключения:

```csharp
client.Disconnected += (reason) =>
{
    Console.WriteLine($"Отключён: {reason}");
};
```

## Регистрация RPC-методов

Метод на сервере, который смогут вызвать все клиенты:

```csharp
var indicator = new Indicator.Func<string>("SendMessage");
server.RPC.RegisterMethod((string msg) =>
{
    Console.WriteLine($"Сообщение: {msg}");
}, indicator);
```

Метод на клиенте, который сможет вызвать сервер:

```csharp
var indicator = new Indicator.Func<int, int>("UpdateScore");
client.LocalRPC.RegisterMethod((int playerId, int score) =>
{
    Console.WriteLine($"Игрок {playerId}: {score} очков");
}, indicator);
```

Метод с возвращаемым значением:

```csharp
var indicator = new Indicator.FuncOut<DateTime>("GetServerTime");
server.RPC.RegisterMethod(() => DateTime.UtcNow, indicator);
```

Снятие регистрации:

```csharp
IRPCRemoveHandle handle = server.RPC.RegisterMethod(...);
handle.Remove();
```

Групповое снятие:

```csharp
var group = new RemoveHandleGroup();
group.Add(server.RPC.RegisterMethod(...));
group.Add(server.RPC.RegisterMethod(...));
group.RemoveAll();
```

## Вызов удалённых методов

Вызов без ожидания результата (гарантированная доставка):

```csharp
var indicator = new Indicator.Func<string>("SendMessage");
await indicator.RCall("Привет!", client, RCType.Guaranteed);
```

Вызов без гарантии доставки (подходит для частых обновлений позиции):

```csharp
await indicator.RCall("данные", client, RCType.Fast);
```

Вызов с получением результата:

```csharp
var indicator = new Indicator.FuncOut<DateTime>("GetServerTime");
DateTime time = await indicator.RCall(client, RCType.ReturnWait);
```

## Типы вызовов (RCType)

`Fast` : отправить и забыть. Пакет может не дойти. Подходит для потоковых данных (позиции, повороты), где следующий пакет сделает предыдущий неактуальным.

`Guaranteed` : гарантированная доставка без ожидания ответа. Для событий, которые должны дойти (чат, команды).

`ReturnWait` : гарантированная доставка с ожиданием возвращаемого значения. Для запросов (получить время, проверить авторизацию).

`Forwarding` : сервер перенаправляет вызов указанным клиентам. Для relay-сценариев.

`FastForwarding` : то же, но без гарантии доставки.

## Перенаправление вызовов

Сервер может перенаправлять вызовы от одного клиента другим:

```csharp
var indicator = new Indicator.Func<string>("BroadcastMessage");
server.RPC.RegisterForwarding(indicator, (Client sender) => server.ServerClients);
```

В этом примере любое сообщение, отправленное клиентом с типом `RCType.Forwarding`, будет передано всем остальным подключённым клиентам.

## Сжатие

Включается до запуска сервера или подключения клиента (настройки должны совпадать):

```csharp
server.UseCompression = true;   // LZ4
client.UseCompression = true;
```

## Шифрование

EMI использует AES-256-GCM. Ключ **никогда не передаётся по сети открытым текстом** — его
согласует выбранная стратегия обмена ключами (`IKeyExchange`). Уровень защиты выбирается
под вашу инфраструктуру и модель угроз — см. [лестницу уровней](security.md).

Базовое включение (уровень 2, RSA key-transport — защита от пассивной прослушки):

```csharp
// Сервер
server.UseEncryption = true;    // при Start() создаётся RSA-стратегия по умолчанию
server.Start("127.0.0.1#9000");

// Клиент
client.UseEncryption = true;    // получит и проверит ключ в рукопожатии
await client.Connect("127.0.0.1#9000", token);
```

Защита от активного MITM (уровень 3, пиннинг публичного ключа сервера):

```csharp
// Сервер: стабильная RSA-пара, публичный ключ раздаётся клиентам
var kex = RsaKeyExchange.CreateServer();
byte[] serverPublicKey = kex.ExportPublicKey();   // встроить в билд клиента
server.UseEncryption = true;
server.KeyExchange = kex;

// Клиент: сверяет ключ сервера с закреплённым
client.UseEncryption = true;
client.KeyExchange = RsaKeyExchange.CreateClientPinned(serverPublicKey);
```

Pre-Shared Key (уровень 1, ключ роздан вне сети, по проводу не идёт вообще):

```csharp
byte[] psk = /* 32 байта, розданы обеим сторонам безопасно */;
server.UseEncryption = true;
server.KeyExchange = new PreSharedKeyExchange(psk);
client.UseEncryption = true;
client.KeyExchange = new PreSharedKeyExchange(psk);
```

Подробнее о выборе уровня, гарантиях и ограничениях — [docs/security.md](security.md).

## Согласование версий (handshake)

После транспортного соединения EMI выполняет собственное рукопожатие. Версия **библиотеки** проверяется всегда (точное равенство — несовпадение рвёт соединение). Версию **игры** задаёте вы, и правило проверки настраивается:

```csharp
// Точное совпадение версии игры
server.GameVersion = "1.4.2";
server.GameVersionPolicy = GameVersionPolicy.Exact;

client.GameVersion = "1.4.2";   // не совпадёт → EMIHandshakeException на Connect
```

Кастомное правило (например, разрешить любой тот же major):

```csharp
server.GameVersionPolicy = GameVersionPolicy.Custom;
server.GameVersionValidator = (string local, string remote, out string reason) =>
{
    reason = null;
    if (local.Split('.')[0] == remote.Split('.')[0]) return true;
    reason = $"несовместимая версия: {local} vs {remote}";
    return false;
};
```

При несовместимости `Connect` **бросает** `EMIHandshakeException` с полем `Reason`:

```csharp
try
{
    await client.Connect("127.0.0.1#9000", token);
}
catch (EMIHandshakeException ex)
{
    Console.WriteLine($"Отказ ({ex.Reason}): {ex.Message}");
}
```

По умолчанию (`GameVersionPolicy.Disabled`) версия игры не проверяется.

## Поток исполнения RPC (Unity и другие движки)

По умолчанию обработчики выполняются на пуле потоков. Обычные вызовы `RCType.Guaranteed` начинают исполнение в порядке своего канала.

Движки вроде Unity требуют, чтобы колбэки исполнялись в главном потоке. Задайте диспетчер:

```csharp
// Unity: складываем вызовы в очередь и качаем помпу в главном потоке
var pump = new PumpDispatcher();
client.Dispatcher = pump;          // или server.Dispatcher — наследуется всеми клиентами

void Update() => pump.Pump();      // RPC-обработчики выполнятся здесь, в main-потоке (FIFO)
```

Готовые стратегии:

| Диспетчер | Где исполняет | Порядок |
|---|---|---|
| `ThreadPoolDispatcher` (по умолчанию) | пул потоков | упорядоченный старт обычных guaranteed-вызовов |
| `PumpDispatcher` | поток, вызвавший `Pump()` | FIFO |
| `SynchronizationContextDispatcher` | захваченный контекст (Unity/WPF main) | FIFO |
| `InlineDispatcher` | сетевой поток приёма, синхронно | последовательный |

`Dispatcher` — это `IRpcDispatcher` с единственным методом `Post(Action call)`. Реализовав
его самостоятельно, можно задать любую модель: ограниченный параллелизм, приоритетную очередь,
маршрутизацию тяжёлых вызовов на пул, а лёгких — в main-поток и т.п. Выбор потоков и порядка —
это свойство диспетчера, а не библиотеки.

Приёмный цикл разбирает заголовок. Диспетчер распаковывает аргументы и запускает обработчик.

Бюджет кадра: `Pump()` исполняет всё накопленное, `Pump(int max)` — не более N вызовов,
`Pump(TimeSpan budget)` — пока не истечёт время, `Pump(int max, TimeSpan budget)` — комбинированно.
Бюджет проверяется между вызовами (не прерывает уже запущенный обработчик), но хотя бы один
вызов исполняется всегда.

**Async-обработчики (`async Task` / `async Task<T>`) не блокируют поток диспетчера.** Регистрация
таких методов сохраняет `Client.CurrentCaller` после `await`. Поток продолжения определяет текущий `SynchronizationContext` и код обработчика.

> **Headless:** там `AcceptPacket` исполняется синхронно на вашем потоке — для main-потока
> движка просто вызывайте его из главного цикла. Отдельный диспетчер не нужен.

Можно добавить свой middleware:

```csharp
server.Middlewares = new IPacketMiddleware[] { new MyCustomMiddleware() };
```

## Строгая очерёдность RPC

По умолчанию обычные guaranteed-вызовы используют общий канал 0. Для точечного управления можно отключить глобальную очерёдность и назначить каналы отдельным методам.

Глобально — все guaranteed-вызовы отправителя идут строго по порядку (общий канал 0):

```csharp
client.OrderedGuaranteed = true;   // задать до отправки вызовов
```

Точечно — упорядочить только выбранные методы. Методы одного канала упорядочены друг
относительно друга; разные каналы независимы (не блокируют друг друга при потере/задержке):

```csharp
client.OrderedGuaranteed = false;
var move = new Indicator.Func<int, float, float>("Move");
var fire = new Indicator.Func<int>("Fire");

client.SetOrderedChannel(move.ID, channel: 1);
client.SetOrderedChannel(fire.ID, channel: 1);   // Move и Fire упорядочены между собой
```

Очерёдность — свойство **отправителя**: получатель всегда восстанавливает порядок через
reorder-буфер. Гарантируется порядок **старта** обработчиков; для `async`-обработчиков порядок
их завершения не гарантируется (иначе один медленный вызов блокировал бы канал). Если
guaranteed-пакет упорядоченного канала теряется надолго (выход за окно ~8192), соединение
разрывается с явной причиной — молчаливой потери порядка не бывает.

> Строгий порядок наблюдается детерминированно с последовательным диспетчером
> (`InlineDispatcher`, `PumpDispatcher`, `SynchronizationContextDispatcher`); с
> `ThreadPoolDispatcher` порядок старта сохраняется, но исполнение обработчиков параллельно.

## SyncInterface (интерфейсы как RPC-контракт)

Самый удобный способ работы с RPC. Определяете обычный C#-интерфейс, а библиотека генерирует прокси через IL-emit.

Определение контракта:

```csharp
public interface IGameAPI
{
    void SendChat(string message);

    [OnlyServer]
    int GetPlayerCount();

    [RCTypeOption(RCType.Fast)]
    void UpdatePosition(float x, float y, float z);

    Task<bool> AuthenticateAsync(string token);
}
```

На сервере: регистрация реализации:

```csharp
var sync = new SyncInterface<IGameAPI>("GameAPI");
sync.RegisterClass(server, new GameAPIImplementation());
```

На клиенте: получение прокси:

```csharp
var sync = new SyncInterface<IGameAPI>("GameAPI");
IGameAPI api = sync.NewIndicator(client);

api.SendChat("Привет");
bool ok = await api.AuthenticateAsync("my-token");
```

Атрибуты:

`[OnlyServer]` : метод вызывается только клиентом на сервере.

`[OnlyClient]` : метод вызывается только сервером на клиенте.

`[RCTypeOption(RCType.Fast)]` : переопределение типа доставки для конкретного метода.

`[Ordered(channel)]` : строгая очерёдность вызовов метода на заданном канале (только для guaranteed-доставки). Регистрируется на клиенте при создании прокси через `NewIndicator`.

`[AsyncCompile]` : пометка для асинхронной компиляции.

## Работа с UDP v2

Сервер и клиент используют `NetUDPv2Service.Service`. В этом примере они работают в одном процессе. После подключения `Accept` возвращает серверную сторону соединения.

```csharp
using System.IO;
using System.Threading;
using EMI;
using EMI.NetUDPv2;

var server = new Server(NetUDPv2Service.Service);
server.Start("127.0.0.1#9000");
var accepting = server.Accept();

var client = new Client(NetUDPv2Service.Service);
if (!await client.Connect("127.0.0.1#9000", CancellationToken.None))
    throw new IOException("Не удалось подключиться к серверу");
Client peer = await accepting;
```

UDP v2 фрагментирует крупные сообщения, повторно отправляет неподтверждённые фрагменты надёжных вызовов и отслеживает разрыв соединения.

## Удалённые потоки (NetStream)

Подключите проект `EMI.NetStream` и добавьте `using EMI.NetStream;`. В примере ниже `peer` и `client` — два конца соединения из предыдущего раздела. Хост регистрирует обработчики на стороне сервера и остаётся открытым до завершения скачивания.

```csharp
const int hostId = 1;
using var host = new FilesHost(peer, hostId,
    name => name == "data.bin" ? File.OpenRead("data.bin") : null);

using var localFile = File.Create("local.bin");
bool ok = await FileDownloader.Download(
    client,
    hostId: hostId,
    fileName: "data.bin",
    destination: localFile,
    progress: info => Console.WriteLine($"{info.Percent:F1}%"));
if (!ok)
    Console.WriteLine("Файл недоступен на сервере");
```

Для доступа к отдельному потоку сервер создаёт `NetStreamHost`. При запуске в разных процессах передайте клиенту числовой `streamHost.ID` через RPC приложения.

```csharp
using var source = File.OpenRead("data.bin");
using var streamHost = NetStreamHost.Create(peer, source);
using var remoteStream = await NetStreamRemote.Open(client, streamHost.ID);
byte[] buf = new byte[1024];
int read = await remoteStream.ReadAsync(buf, 0, buf.Length, CancellationToken.None);
await remoteStream.CloseAsync();
```

`NetStreamRemote` реализует `System.IO.Stream`. Возможность чтения, записи и позиционирования зависит от потока на сервере.

## Headless (пользовательский транспорт)

Передайте функцию отправки в конструктор `HeadlessHandler`. Параметр `guaranteed` задаёт режим доставки внешнего транспорта. В примере транспорт получает копию полезных байтов и может отправить её асинхронно.

```csharp
using EMI.Headless;
using EMI.Indicators;
using EMI.NGC;

static HeadlessHandler CreateHandler(Action<byte[], bool> send)
{
    var handler = new HeadlessHandler((packet, guaranteed) =>
    {
        byte[] data = packet.Bytes.AsSpan(packet.Offset, packet.Length - packet.Offset).ToArray();
        send(data, guaranteed);
    });
    var indicator = new Indicator.Func<string>("SendMessage");
    handler.RPC.RegisterMethod((string message) => Console.WriteLine(message), indicator);
    return handler;
}

// Вызвать при получении одного полного пакета от транспорта.
static void Receive(HeadlessHandler handler, byte[] data) =>
    handler.AcceptPacket(new EasyArray(data));
```

## Настройки клиента

```csharp
client.PingTimeout = TimeSpan.FromMinutes(2);       // таймаут отключения при потере связи
client.PingPollingInterval = TimeSpan.FromSeconds(10); // частота пинга
client.MaxPacketAcceptSize = 10 * 1024 * 1024;       // максимальный размер пакета (10 МБ)
```

Доступные метрики:

```csharp
TimeSpan ping = client.Ping;              // текущий RTT
int speed = client.SendByteSpeed;          // скорость отправки (байт/сек)
float delivered = client.DeliveredRate;    // доля доставки по оценке транспорта (0.0 .. 1.0)
```

## Отладчик

Для использования встроенного отладчика:

1. Соберите `EMI` в конфигурации DEBUG.
2. Передайте в `EDebuggerServer` рабочий сервер и TCP-транспорт для подключения отладчика.

```csharp
var debugServer = new EDebuggerServer(server, NetTCPV3Service.Service);
debugServer.Start("127.0.0.1#9001");
```

3. Запустите приложение `EMI.Debugger` и подключитесь к `127.0.0.1#9001`.

Отладчик показывает состояние сервера и клиентов, зарегистрированные RPC-методы, пул NGC и поток логов.

## Логирование

В Debug и Release можно подписаться на журнал клиента или сервера.

```csharp
server.Logger.OnMessage += (client, type, time, message) =>
{
    Console.WriteLine($"[{time:T}] {type} {message}");
};
```

Типы: `Message`, `Warning`, `Error`, `CriticalError`.

В Debug библиотека также пишет в консоль. В Release сообщения получает подписчик события.
