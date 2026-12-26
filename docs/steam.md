# Steam P2P и обычная локальная сеть

Основная сборка `EMI.sln`, сервер TCP/UDP и их потребители обходятся без Steamworks. Для P2P есть два дополнительных слоя.

* `EMI.Steam` даёт `SteamTransport` поверх `ISteamSocketApi`. У него нет зависимости от SDK. Для связки с уже имеющейся обёрткой игры достаточно реализовать этот интерфейс.
* `EMI.Steamworks` подключает [Steamworks.NET 2024.8.0](https://www.nuget.org/packages/Steamworks.NET/2024.8.0). Для живого подключения нужны подходящая нативная библиотека Steam из поставки игры, её AppID и две авторизованные установки с доступом к игре.

## Подключение

Вызовите `SteamAPI.Init()` и проверьте результат. Создайте **один** `SteamworksSockets` на процесс и разделите один `SteamTransport` между слушателями и клиентами. Транспорт владеет переданным адаптером. Освободите сервер, клиентов и транспорт до `SteamAPI.Shutdown()`. Полный пример с обработкой ошибок есть в [SteamProbe](../tools/SteamProbe/Program.cs).

```csharp
using var steam = new SteamTransport(new SteamworksSockets(ownCallbacks: true),
    id => id == invitedId);
using var stop = new CancellationTokenSource();
var worker = Task.Run(() => steam.RunAsync(stop.Token));
try
{
    await using var server = new Server(steam, config);
    server.Start("7");
    server.Listen(NetTCPService.Service, lanAddress);
    var first = await server.Accept(token);
    await first.Completion.WaitAsync(token);
}
finally
{
    stop.Cancel();
    await worker;
}
```

Порт `7` виртуальный. На стороне гостя используйте `new Client(steam, config)` и `await client.Connect(hostId + "#7", token)`. Входящий запрос на [CreateListenSocketP2P](https://partner.steamgames.com/doc/api/ISteamNetworkingSockets?l=english#CreateListenSocketP2P) проходит быструю синхронную проверку SteamID, затем `AcceptConnection` либо немедленное закрытие. Храните список приглашённых локально. Блокирующий сетевой поиск внутри проверки задерживает все каналы. Гость использует `ConnectP2P`. Смена SteamID при подключении приводит к отказу.

После установления канала обе стороны проходят обычное согласование EMI. Установите `ServerOptions.Admit` для общей политики допуска по `PeerIdentity` и подключайте привилегированные интерфейсы только нужному соединению. Фильтр SteamID действует только на Steam. У слушателя TCP своя проверка адреса и личности. Наличие подключённого клиента само по себе не даёт прав администратора. См. [безопасность](security.md).

## Обработка событий

`Pump()` получает изменения состояния и до 64 сообщений каждого готового канала за проход. Вызывайте его регулярно, в том числе при загрузке сцены. `RunAsync` выполняет этот же цикл с запрошенной паузой 5 мс. Не запускайте оба варианта одновременно.

* С `ownCallbacks: true` вызывается `SteamAPI.RunCallbacks()` для всего приложения. Выносите цикл на рабочий поток, только если все обработчики приложения это допускают. Игровую логику можно передавать на основной поток через диспетчер EMI.
* По умолчанию адаптер вызывает `SteamNetworkingSockets.RunCallbacks()`. Приложение продолжает заниматься остальными событиями Steam. Учитывайте требования своего SDK и потока, на котором обрабатываются события. См. [описание RunCallbacks в заголовке Valve](https://github.com/ValveSoftware/GameNetworkingSockets/blob/master/include/steam/isteamnetworkingsockets.h).
* Указатель `UnmanagedCallersOnly` передаётся при создании каждого канала через [Callback_ConnectionStatusChanged](https://github.com/ValveSoftware/GameNetworkingSockets/blob/master/include/steam/steamnetworkingtypes.h). Обработчик копирует статус в очередь. Чтение сообщений сохраняет границы пакетов и возвращает каждое нативное сообщение через `Release` даже при ошибке.
* Транспорт объявляет предел `MaxMessage` из SDK. Файл передавайте через NetStream с согласованным размером блока. При `LimitExceeded` надёжная отправка ждёт освобождения очереди с ограничением 10 секунд и поддержкой отмены. `Fast` можно пропустить. Канал Steam обслуживает транспорт, пересылку RPC выбирает сервер, а восстановлением мира занимается [модуль кооператива](host-migration.md).

## Проверка

Из корня EMI с .NET 10 выполните следующие команды.

```powershell
dotnet run -c Release --project tools/SteamProbe
dotnet publish tools/SteamProbe -c Release -r win-x64 -p:PublishAot=true
./tools/SteamProbe/bin/Release/net10.0/win-x64/publish/SteamProbe.exe
```

Без аргументов программа вызывает нативную точку входа с синтетической структурой статуса и запускает два имитатора API вместе с реальным TCP на loopback. Она проверяет одно приглашение и один отказ, согласованный предел, повтор после занятости, `Fast`, двусторонний обмен, работу при паузе основного потока на 1000 мс с тайм-аутом пинга 600 мс и продолжение работы TCP после отключения P2P. Эти проверки пройдены в .NET 10 JIT и NativeAOT win-x64. Живой обмен через инфраструктуру Steam требует отдельного прогона.

Для проверки со Steam запустите в пределах 90 секунд по одной программе на участника. Замените переменные собственными идентификаторами и IP-адресом хоста в доверенной сети.

```powershell
# Хозяин
./SteamProbe.exe host $invitedSteamId "$hostIPv4#45273"
# Приглашённый участник
./SteamProbe.exe join $hostSteamId
# Участник по TCP. SteamAPI.Init не вызывается
./SteamProbe.exe lan "$hostIPv4#45273"
```

Если третий участник не нужен, опустите второй аргумент после `host` и запускайте только `host` и `join`. При указанном IP демонстрационный сервер ожидает два подключения, печатает личности и ждёт завершения обоих сеансов. Защитите тестовый TCP-порт средствами сети. У каждого гостя должен появиться `Echo OK`. Для проверки отказа сначала попробуйте войти с другого разрешённого для теста аккаунта, которого нет в списке приглашённых.
