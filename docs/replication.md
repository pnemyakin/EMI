# Репликация динамических объектов

Для двери, уже включённой в карту, достаточно `IDoorRpc.Bind` на существующий объект. Игра присылает полное значение состояния при входе и повторной загрузке региона. `[Latest]` на нескольких методах одной группы защищает от старых значений, в том числе в очереди игрового потока. При ремонте ключ и привязка сохраняются. Такой вариант проверяет [MapDoorTests](../Test.SyncInterface/MapDoorTests.cs).

Используйте `EMI.Replication`, когда сеть должна сообщать о появлении, скрытии или окончательном удалении объекта. Выбор получателей, способ хранения и момент отправки настраиваются независимо.

## Первое подключение

Ниже приведён `Program.cs` для отдельного проекта `World.Game` с пакетами `EMI`, `EMI.Replication`, `EMI.NetTCP` версии 8.0.0 и `SmartPackager` версии 4.0.0. Для проверки логики игра хранит числа. В обычной игре типы параметров создания и состояния часто различаются.

```csharp
using System;
using System.Threading;
using EMI;
using EMI.NetTCP;
using EMI.Replication;
using SmartPackager;
using SmartPackager.Generated;

[assembly: PackRoot(typeof(int), "Number")]

var schema = new ReplicaSchema<int, int>("game.door",
    World_GamePacks.Number, World_GamePacks.Number);
var config = new NetworkConfigurationBuilder().AddModule(schema).Build();
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
var token = timeout.Token;

await using var server = new Server(NetTCPService.Service, config);
using var host = new ReplicaHost<int, int>(server, schema,
    options: new() { Mode = Publication.Manual });
server.Start("127.0.0.1#45271");
var key = host.Replicate(creation: 7, state: 0);
host.Set(key, 42);

await using var guest = new Client(NetTCPService.Service, config);
if (!await guest.Connect("127.0.0.1#45271", token))
    throw new InvalidOperationException("Connection failed");
var peer = await server.Accept(token);
await using var copies = new ReplicaReceiver<int, int>(guest, schema);
await copies.ConnectAsync(token);
await host.FlushAsync(peer, cancellation: token);

if (!copies.TryGet(key.Id, out var item) || item.Key != key || item.State != 42)
    throw new InvalidOperationException("Snapshot failed");
Console.WriteLine($"{item.Creation} {item.State} {item.Revision}");

copies.Destroyed += destroyed => Console.WriteLine($"Removed {destroyed.Id}");
host.Destroy(key);
await host.FlushAsync(token);
copies.Pump();
```

Схемы обоих кодеков участвуют в хеше. Для хранения допустимы только независимые значения `PayloadLifetime.Independent`. Схема публикует служебный протокол с собственным именем. Регистрация фабрик и представлений локальна.

## Кто получает данные

| Режим | Как пользоваться |
| --- | --- |
| Все игроки | `Replicate(creation, state)` назначает положительный идентификатор. Текущие и поздние подписчики получают полное актуальное значение. Можно указать собственный `id`. |
| Группы | Создайте объект с `Visibility.Selective`. Вызовите `AddToGroup(key, region)` и `Subscribe(peer, region)`. Пересекающиеся группы дают одну копию. `Unsubscribe` завершает показ после выхода из последней группы, если нет явной видимости. |
| Внешняя видимость | Для `Selective` вызывайте `Show(peer, key, priority)`, `Update(peer, key, priority)` и `Hide(peer, key)`. Приоритет с большим числом выше. Индивидуальное обновление не затрагивает другого получателя. |

Подписывайте конкретное соединение после успешного `ConnectAsync` получателя. Например, гостевой код может отправить `EnteredRegion` после него. Внешняя видимость и группы дополняют друг друга. Для режима «всем» отдельный `Hide` не отменяет глобальную видимость.

`EntityKey` состоит из номера и поколения экземпляра. Подписка имеет независимый номер и ревизию. При повторном использовании номера новый объект получает другое поколение. Адрес RPC приходит в `Replica.Address`, если приложение передало функцию `ReplicaHost.Bind`. Реализация должна возвращать отдельный `RpcBinding` для пары игрока и объекта. При скрытии или удалении сервер снимает права сразу, а уже отправленные пакеты продолжают свой путь.

## Хранение и отправка

- Встроенное хранилище предоставляет `host.Store`. `Set(key, state)` заменяет значение и помечает изменение. При нескольких изменениях до публикации читается последнее. Для изменяемых ссылочных объектов синхронизируйте запись с чтением снимка.
- С внешним `IReplicaSource<TCreate,TState>` используйте `Track(id)` для регистрации метаданных. В `Read(long id, ref SnapshotWriter<...> writer)` получите согласованные данные, вызовите `writer.Write(creation, state)` ровно один раз и только затем освободите доступ к хранилищу. `IncludeCreation` показывает, нужно ли получать параметры создания. В памяти издателя не остаётся ссылка на срез ECS.
- `MarkDirty(key)` или `MarkDirty(changedKeys)` запускает обновление видимых копий. Для адресной публикации существует `Update(peer, key)`. Скорость движения или расстояние до камеры оценивает игровой код.
- Для верхнеуровневого необобщённого класса `partial` атрибут `[ReplicaConstructor]` на одном конструкторе создаёт статический `CreateReplica(...)`. Атрибут `[Replicated]` на свойстве `partial` с `get` и `set` создаёт хранилище и уведомление при изменении значения. Вызовите `host.Observe(key, source)` для подписки. [Пример с внешним хранилищем](../Test.SyncInterface/ReplicationTests.cs) показывает, как событие сочетается с ручным режимом.

`Publication.Immediate` инициирует выпуск изменений по мере поступления, `Publication.Interval` проверяет непустые очереди на тактах таймера, `Publication.Manual` передаёт накопленное только при `FlushAsync`. Состояние мира не опрашивается фоновым поиском изменённых полей. Стандартные настройки задают до 256 записей и 64 КиБ на пакет, до 512 КиБ за одну выгрузку каждому получателю, до 65 536 ожидающих записей на получателя. `FlushAsync` возвращает байты тела протокола реплик. Один объект должен помещаться в пакет. Большую постройку можно разбить на несколько участков.

## Загрузка сцены

1. Получатель устанавливает адрес привязки и сообщает о готовности издателю. Передача идёт пакетами с подтверждением по каналу 253. Изменение во время формирования или передачи снимка попадёт в следующую публикацию. Устаревшие ревизии не перезаписывают новые.
2. Если сетевое хранилище ещё не готово, задайте `ReplicaOptions.StorageReady = false`. Отложенная очередь ограничена `MaxStagedRecords` и `MaxStagedBytes`, по умолчанию 4 096 записей и 4 МиБ входных тел. Переполнение удаляет отложенные данные и сохраняет сведения о жизненном цикле. `RefreshRequired` указывает, что нужен свежий снимок. Вызовите `await receiver.SetStorageReadyAsync(true)` и продолжайте публикацию. После отмены запроса его можно повторить.
3. Хранилище и визуальная сцена независимы. В `IReplicaView.Create` получите компонент из пула, установите параметры и при необходимости верните `IDisposable` для снятия привязок. `Update` применяет последнее значение. `Release` возвращает активный компонент движку. Вызывайте `receiver.Pump(40, TimeSpan.FromMilliseconds(2))` из игрового цикла. Бюджет проверяется между операциями, он не прерывает дорогую фабрику на полпути.
4. `Passive = true` или `SetActive(id, false)` сохраняет сетевые данные без активного представления. `SetActive(id, true)` активирует локальную копию без повторной передачи. Это не прекращает обновления на сервере. Для прекращения рассылки нужна смена видимости.
5. `DisposeAsync` получателя отзывает старый адрес и сообщает издателю об отписке, пока соединение доступно. При выгрузке вызовите `Pump` и для оставшихся освобождений. Затем можно зарегистрировать нового получателя на том же клиенте. Если заменён и издатель, сообщите новый `host.Address(peer)` приложению и укажите его в параметре `authority` конструктора получателя.

## Кто удаляет объект

`host.Destroy(key)` выполняет владелец мира. У гостя нет служебной команды удаления. Игровой `TryDemolish` проверяет права на сервере, после чего сервер сам вызывает `Destroy`. Уничтожение порождает одно событие `Destroyed` для объявленного экземпляра, даже если его представление не успело появиться. Скрытие, отключение, пассивное состояние и освобождение локальной копии не порождают этого события. Отказ, повторы, поздние сообщения, восстановление после переполнения и замена сцены покрыты [ReplicationTests](../Test.SyncInterface/ReplicationTests.cs).

[Проверка внешней ECS в NativeAOT](../tools/ReplicaProbe/Program.cs) · [Смена хоста](host-migration.md) · [Измерения](measurements.md)
