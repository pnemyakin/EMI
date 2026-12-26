# EMI 8.0

EMI связывает приложения на .NET 10 через TCP, UDP или внешний канал. Вы описываете RPC обычным интерфейсом C#. Генератор Roslyn создаёт прокси, обработчики и код сериализации SmartPackager 4. Один и тот же контракт работает под JIT и NativeAOT.

[Подключение и переход с 7.1](docs/getting-started.md) · [API](docs/api-reference.md) · [Протокол](docs/architecture.md) · [Безопасность](docs/security.md) · [Репликация](docs/replication.md) · [Измерения](docs/measurements.md) · [Нагрузка при 60 Гц](docs/ticks.md)

## Первый вызов

Для сборки из исходников поместите каталоги `EMI` и `SmartPackager` рядом и используйте ветку `develop` обоих проектов. Установите .NET 10 SDK. Готовые программы [клиента](tools/Probe.Client) и [сервера](tools/Probe.Server) используют одну [библиотеку контрактов](tools/Probe.Contracts).

```powershell
dotnet build EMI.sln -c Release
dotnet test EMI.sln -c Release --no-build
./tools/Test-Peers.ps1 -JitOnly -Calls 3000
```

Для отдельного приложения `Arena.Game` подключите [локальные пакеты](docs/getting-started.md#packages) `EMI` и `EMI.NetTCP` версии `8.0.0`. Этот `Program.cs` запускает обе стороны в одном процессе и печатает `42`.

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EMI;
using EMI.Generated;
using EMI.NetTCP;

var network = new NetworkConfigurationBuilder()
    .AddModule(Arena_GameContracts.Instance)
    .Build();

using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
await using var server = new Server(NetTCPService.Service, network);
using var handle = IArenaRpc.Share(server, new Arena());
server.Start("127.0.0.1#45270");

await using var client = new Client(NetTCPService.Service, network);
if (!await client.Connect("127.0.0.1#45270", limit.Token))
    throw new InvalidOperationException("Connection failed");
var peer = await server.Accept(limit.Token);
var game = IArenaRpc.Remote(client);
Console.WriteLine(await game.Add(40, 2, limit.Token));
await client.CloseAsync();
await peer.Completion.WaitAsync(limit.Token);

[RpcContract("arena")]
public interface IArena
{
    [OnlyServer] Task<int> Add(int x, int y);
}

public sealed class Arena : IArena
{
    public Task<int> Add(int x, int y) => Task.FromResult(checked(x + y));
}
```

Здесь `Arena_GameContracts.Instance` определяется именем сборки. Обе стороны добавляют одинаковый набор модулей до `Build()`. Обработчики подключаются отдельно. `Share` устанавливает реализацию для всех соединений сервера, `Bind` — для одного клиента и экземпляра. Вызывающая сторона пользуется `Remote`.

## Что подключать

| Проект | Назначение |
| --- | --- |
| `EMI` | Сеанс, контракты, диспетчеры, пересылка, ограничения нагрузки, сетевые часы и передача отдельных пакетов. Пакет включает генератор. |
| `EMI.NetTCP`, `EMI.NetUDP` | Сокетные транспорты. Один сервер может слушать несколько адресов и транспортов одновременно. |
| `EMI.NetStream` | Чтение и запись блоками с 64-битными позициями, загрузка файла с ограниченным окном запросов. |
| `EMI.Batching` | Ручная или периодическая отправка накопленных уведомлений. |
| `EMI.Replication` | Динамические реплики, группы видимости, интеграция с ECS и [смена хоста](docs/host-migration.md). |
| `EMI.Steam`, `EMI.Steamworks` | [Адаптер Steam P2P](docs/steam.md) и отдельная интеграция Steamworks.NET. |

**Переход с 7.1 требует одновременного обновления обеих сторон.** Изменились формат SmartPackager и протокол EMI. Ветка `EMI.NetUDP` продолжает прежнюю реализацию `EMI.NetUDPv2`. Для объектов существующей карты достаточно привязки и `[Latest]`. Модуль репликации нужен, когда сеть определяет создание и удаление экземпляров.

## Проверки и ограничения

Для NativeAOT с приоритетом скорости укажите `<OptimizationPreference>Speed</OptimizationPreference>` в проекте каждого конечного приложения. Пакеты EMI и SmartPackager эту настройку в проект клиента или сервера не передают.

[Инструкция для JIT и NativeAOT](docs/getting-started.md#checks) описывает отдельные процессы, проверку несовпадения модулей и диагностическую сборку. [Отправка и приём RPC](docs/notifications.md) показывают время и выделения памяти до и после изменений в обработке уведомлений. Для игрового сервера приведены [пример тика](docs/delivery.md#отправка-за-один-игровой-тик), [расходы на открытие пачек и обслуживание UDP](docs/batch-cost.md) и [нагрузка на 32 клиентах при 60 Гц](docs/ticks.md). [Измерения](docs/measurements.md) отделяют локальные тесты от симуляции маршрута. Результат на конкретном интернет-маршруте зависит от сети, оборудования и правил хостинга. Для проверки Steam на реальных учётных записях потребуется собственное окружение игры.

Целевые платформы этой версии — .NET 10 JIT и NativeAOT. Совместимость с Unity, .NET Framework и сетевым форматом 7.x не заявлена.

[Техническое задание](docs/emi-8.md) · [Лицензия MIT](LICENSE.txt)
