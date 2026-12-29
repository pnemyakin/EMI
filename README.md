# EMI 8.0

**EMI — сетевая библиотека для многопользовательских игр и приложений реального времени на .NET 10.** С её помощью клиент и сервер вызывают методы друг у друга и синхронизируют состояние игрового мира. Вы описываете команды обычными интерфейсами C#. EMI берёт на себя упаковку аргументов, доставку и вызов обработчика.

Игрок нажимает «Открыть ворота». Сервер проверяет, есть ли у него ключ. Если ключ подошёл, все во дворе видят, как расходятся створки. А что увидит тот, кто придёт через минуту?

В EMI **удалённый вызов (RPC)** передаёт команду серверу и возвращает результат проверки. **Репликация** сообщает об изменении тем, кто видит ворота. Игрок, который придёт позже, получит их текущее состояние и сразу увидит открытый проход. Хранить и повторять для него историю команд не нужно.

## Что это даёт игре

- **Меньше данных на каждом тике.** Вы выбираете поля для синхронизации. Если у персонажа изменилось только здоровье, EMI может отправить одно поле. Несколько уведомлений за тик можно объединить в одну отправку.
- **Свежие координаты при потерях.** Для движения можно пропускать устаревшие промежуточные значения. Когда объект остановится, EMI отправит конечное положение с подтверждением.
- **Свобода выбора движка и транспорта.** EMI не привязана к конкретному игровому движку. Сервер может одновременно принимать соединения по TCP и UDP. Для Steam P2P и собственного транспорта сохраняются те же интерфейсы игры.

При сборке EMI создаёт код вызова и обработки методов, а [SmartPackager 4.0](https://github.com/pnemyakin/SmartPackager/tree/v4.0.0) — код записи и чтения аргументов. Это работает в JIT и NativeAOT. Если клиент и сервер собраны с разными сетевыми контрактами, они обнаружат расхождение при подключении, до первого игрового вызова.

В [локальном тесте по TCP и UDP](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/release-benchmarks.md) сервер отправлял 32 обновления каждому из 32 клиентов 60 раз в секунду. При такой нагрузке все 3 600 тиков с короткими сообщениями о движении уложились в 16,67 мс. Сервер и клиенты работали на одной машине.

[Подключение](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/getting-started.md) · [API](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/api-reference.md) · [Репликация](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/replication.md) · [Безопасность](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/security.md) · [Замеры](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/release-benchmarks.md)

## Первый вызов

Пусть клиент запрашивает счёт игрока № 7. Для примера сервер и клиент работают в одном процессе и соединяются по TCP. Нужны SDK .NET 10 и свободный локальный порт 45270.

Распакуйте [EMI-8.0.0-net10.0.zip](https://github.com/pnemyakin/EMI/releases/download/v8.0.0/EMI-8.0.0-net10.0.zip). В папке `feed` есть пакеты EMI и SmartPackager 4.0. Запустите команды из каталога, содержащего `feed`.

```powershell
dotnet new console -f net10.0 -o Arena.Game
dotnet add Arena.Game/Arena.Game.csproj package EMI --version 8.0.0 --source ./feed
dotnet add Arena.Game/Arena.Game.csproj package EMI.NetTCP --version 8.0.0 --source ./feed
```

Если вы работаете из исходников, [соберите локальные пакеты](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/getting-started.md#packages) перед выполнением этих команд. Генератор входит в пакет `EMI`.

Замените содержимое `Arena.Game/Program.cs` следующим кодом.

```csharp
using EMI;
using EMI.NetTCP;

const string address = "127.0.0.1#45270";
var network = NetworkConfiguration.Create(IArenaRpc.Module);
using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));

var scores = new Dictionary<int, int> { [7] = 1200 };
await using var server = new Server(NetTCPService.Service, network);
using var handler = IArenaRpc.Share(server,
    (playerId, _) => Task.FromResult(scores.GetValueOrDefault(playerId)));
server.Start(address);

await using var client = new Client(NetTCPService.Service, network);
if (!await client.Connect(address, limit.Token))
    throw new InvalidOperationException("Connection failed");

var peer = await server.Accept(limit.Token);
IArena arena = IArenaRpc.Remote(client);
Console.WriteLine(await arena.GetScore(7, limit.Token));

await client.CloseAsync();
await peer.Completion.WaitAsync(limit.Token);

[RpcContract("arena")]
public interface IArena
{
    [ToServer] Task<int> GetScore(int playerId, CancellationToken token = default);
}
```

Запустите `dotnet run -c Release --project Arena.Game`. Клиент напечатает `1200`.

- **`IArenaRpc.Module`** добавляет контракт в общую конфигурацию. Класс `IArenaRpc` создаётся при сборке. `[ToServer]` указывает, где выполняется метод.
- **`Share`** регистрирует один обработчик для всех соединений сервера. Для интерфейса с одним методом достаточно лямбды. Второй параметр в примере принимает токен отмены.
- **`Remote`** создаёт прокси. Его можно сохранить и передавать игровому коду как `IArena`.

Для разных процессов вынесите интерфейс и модели в [общий проект контрактов](https://github.com/pnemyakin/EMI/blob/v8.0.0/tools/Probe.Contracts). В репозитории есть отдельные приложения [сервера](https://github.com/pnemyakin/EMI/blob/v8.0.0/tools/Probe.Server/Program.cs) и [клиента](https://github.com/pnemyakin/EMI/blob/v8.0.0/tools/Probe.Client/Program.cs).

## Как передавать игровые данные

| Задача | Что использовать |
| --- | --- |
| Запросить счёт или купить предмет | [`Task<T>`](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/api-reference.md#что-означает-завершение) возвращает результат обработчика. |
| Отправить событие нескольким игрокам | [`Broadcast`](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/delivery.md) выбирает получателей. `EMI.Batching` объединяет уведомления за тик. |
| Передавать движение через RPC | [`[Fast, Latest]` и `[Latest]`](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/api-reference.md#контракт-и-прокси) в одной группе на одном адресе для промежуточного и конечного положения. |
| Создать объект у клиента и обновлять выбранные поля | [`EMI.Replication`](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/replication.md#fields) следит за видимостью и изменениями полей с `[Replicated]`. |
| Выполнить обработчик на потоке игры | [`PumpDispatcher`](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/api-reference.md#диспетчеры-и-нагрузка) передаёт управление игровому циклу. |
| Заменить реализацию при открытом соединении | [`Bind` и `binding.Replace(next)`](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/api-reference.md#замена-обработчика-при-живом-соединении) сохраняют адрес и существующие прокси. |

**Для движения** уже реплицируемого объекта включите [`schema.WithLatestUpdates()`](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/replication.md#latest). Следующее значение может уйти сразу после потери предыдущего. После паузы EMI гарантированно отправляет конечное состояние. Для объектов с большим инвентарём обновляйте координаты отдельно от содержимого рюкзака.

**Для покупки** отправьте одну команду `Buy(itemId)`. Сервер проверяет права и сохраняет списание и выдачу предмета в одной транзакции. При разрыве связи до ответа команда уже могла выполниться. Перед повтором уточните результат на сервере.

## Транспорты и дополнительные модули

- [TCP и UDP](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/getting-started.md#один-сервер-несколько-входов) можно принимать на одном сервере. Подключайте нужные пакеты `EMI.NetTCP` и `EMI.NetUDP`.
- [`EMI.NetStream`](https://github.com/pnemyakin/EMI/blob/v8.0.0/TestNetFileStream/Program.cs) открывает удалённые потоки и передаёт файлы.
- [`EMI.Steam` и `EMI.Steamworks`](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/steam.md) добавляют Steam P2P.
- [Смена хоста](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/host-migration.md) входит в `EMI.Replication`.

## Перед выпуском

**При переходе с 7.1** пересоберите обе стороны и общие контракты. Сетевой формат изменился. При замене старых атрибутов обратите внимание на [направление вызова](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/getting-started.md#переход-с-71).

**При отказе `ContractMismatch`** сравните записи в локальных журналах сервера и клиента. `network.FormatContracts()` возвращает имена и хеши отдельных контрактов. При согласовании схем по сети передаётся только общий хеш. [Как найти расхождение](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/api-reference.md#диагностика-contractmismatch).

**Для NativeAOT** задайте `<OptimizationPreference>Speed</OptimizationPreference>` в проекте конечного приложения. [Проверка из исходников](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/getting-started.md#checks) включает обмен между JIT и NativeAOT.

[Протокол](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/architecture.md) · [Проверки и ограничения](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/verification.md) · [Техническое задание](https://github.com/pnemyakin/EMI/blob/v8.0.0/docs/emi-8.md) · [Лицензия MIT](https://github.com/pnemyakin/EMI/blob/v8.0.0/LICENSE.txt)
