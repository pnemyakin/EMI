# EMI

[Техническое задание на EMI 8.0](docs/emi-8.md) · [Исходники стабильной версии 7.1.0](https://github.com/pnemyakin/EMI/tree/v7.1.0)

Сетевая библиотека на C# для построения клиент-серверных приложений реального времени. Предоставляет высокоуровневую систему удалённого вызова процедур (RPC) поверх сменяемых транспортных протоколов, с бинарной сериализацией, шифрованием, сжатием и встроенной диагностикой.

Библиотека создавалась для задач, где нужно вызывать методы на удалённой машине так, как если бы они были локальными, без ручной работы с сокетами и форматами пакетов.

## Возможности

**RPC** : регистрация и вызов удалённых методов с поддержкой до 100 параметров и возвращаемых значений. Гарантированная и негарантированная доставка, серверное перенаправление вызовов между клиентами. Опциональная строгая очерёдность guaranteed-вызовов по каналам (для транспортов без гарантии порядка).

**Handshake** : при установке соединения обе стороны согласуют версию протокола библиотеки (точное равенство), версию игры/приложения (настраиваемая политика) и набор возможностей. Несовместимость → отказ с явной причиной вместо тихого сбоя в рантайме. См. [docs/architecture.md](docs/architecture.md).

**Транспорт** — подключается через интерфейсы `INetworkService`, `INetworkClient` и `INetworkServer`. Для TCP используйте `NetTCPV3Service.Service`, для UDP — `NetUDPv2Service.Service` из модуля `EMI.NetUDPv2`. UDP-транспорт поддерживает надёжную доставку с подтверждениями и повторной отправкой отдельных фрагментов.

**Middleware** : конвейер обработки пакетов. Встроены LZ4-сжатие и AES-256-GCM шифрование. Ключ согласуется через сменяемую стратегию обмена (лестница уровней: off / PSK / RSA / RSA+пиннинг) и **не передаётся открытым текстом**. См. [docs/security.md](docs/security.md).

**SyncInterface** : кодогенерация через IL-emit. Обычный C#-интерфейс превращается в двусторонний RPC-контракт. Поддержка `async Task<T>`, атрибуты `[OnlyServer]`, `[OnlyClient]`, `[RCTypeOption]`.

**NetStream** : прозрачный доступ к `System.IO.Stream` по сети. Чтение, запись, позиционирование удалённых файлов. Высокоуровневый `FileDownloader` с отчётом о прогрессе.

**NGC** — `NGCArray` арендует массив байт из `ArrayPool<byte>.Shared` и возвращает его в пул при вызове `Dispose()`.

**Headless** : RPC-движок без встроенного транспорта — bring-your-own-transport. Для любого внешнего канала (Steam P2P, релей, WebSocket, движковый netcode, in-memory для тестов), где доставку байтов обеспечивает пользователь. Шифрование — PSK или полагаемся на шифрование внешнего транспорта.

**Debugger** : WPF-приложение для подключения к работающему серверу. Просмотр состояния клиентов, зарегистрированных RPC-методов, пула NGC, логов в реальном времени.

## Быстрый старт

Сервер:

```csharp
using System;
using EMI;
using EMI.Indicators;
using EMI.Network.NetTCPV3;

var server = new Server(NetTCPV3Service.Service);
server.UseEncryption = true;
server.UseCompression = true;

var indicator = new Indicator.Func<string>("ChatMessage");
server.RPC.RegisterMethod((string msg) => Console.WriteLine(msg), indicator);

server.Start("127.0.0.1#9000");

while (server.IsRun)
{
    Client client = await server.Accept();
}
```

Клиент:

```csharp
using System.Threading;
using EMI;
using EMI.Indicators;
using EMI.Network.NetTCPV3;

var client = new Client(NetTCPV3Service.Service);
client.UseEncryption = true;
client.UseCompression = true;

if (!await client.Connect("127.0.0.1#9000", CancellationToken.None))
    return;

var indicator = new Indicator.Func<string>("ChatMessage");
await indicator.RCall("Привет!", client, RCType.Guaranteed);
```

## Структура проекта

| Модуль | Назначение | Фреймворк |
|---|---|---|
| EMI | Ядро: RPC, индикаторы, NGC, middleware, headless | netstandard2.1 |
| EMI.NetTCPV3 | TCP-транспорт с сегментацией пакетов | netstandard2.1 |
| EMI.NetUDPv2 | Актуальный UDP-транспорт с надёжной доставкой (версия протокола 3) | netstandard2.1 |
| EMI.NetUDP | Предыдущая реализация UDP-транспорта | netstandard2.1 |
| EMI.SyncInterface | IL-emit компилятор интерфейсов в RPC | netstandard2.1 |
| EMI.NetStream | Удалённые потоки и загрузка файлов | netstandard2.1 |
| EMI.DebugServer | Серверный мост для отладчика | net9.0 |
| EMI.Debugger | WPF-отладчик | net9.0-windows |

## Зависимости для сборки

Проект использует библиотеку **[SmartPackager](https://github.com/pnemyakin/SmartPackager)** для бинарной сериализации. При клонировании репозитория необходимо также клонировать SmartPackager в соседний каталог:

```
Projects/
├── EMI/          ← этот репозиторий
└── SmartPackager/ ← https://github.com/pnemyakin/SmartPackager
```

## Документация

Подробное описание архитектуры, API и примеры использования находятся в каталоге [docs](docs/).

## Лицензия

Смотри [LICENSE.txt](LICENSE.txt).
