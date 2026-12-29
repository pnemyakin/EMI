# Подключение EMI 8.0

Начните с [одного приложения](../README.md#первый-вызов) или с двух независимых точек входа [Probe.Server](../tools/Probe.Server/Program.cs) и [Probe.Client](../tools/Probe.Client/Program.cs). Сетевой интерфейс и данные находятся в [Probe.Contracts](../tools/Probe.Contracts). На клиенте и сервере можно использовать разные классы обработчиков и разные культуры.

## Из исходников

Разместите рядом три каталога `EMI`, `SmartPackager` и `Arena.Game`. Первые два проекта должны быть согласованы по версиям 8.0 и 4.0. Для `Arena.Game.csproj` достаточно такого файла.

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <OutputType>Exe</OutputType>
    <Nullable>enable</Nullable>
    <ImplicitUsings>enable</ImplicitUsings>
    <IsAotCompatible>true</IsAotCompatible>
  </PropertyGroup>
  <ItemGroup>
    <ProjectReference Include="../EMI/EMI/EMI.csproj" />
    <ProjectReference Include="../EMI/EMI.NetTCP/EMI.NetTCP.csproj" />
    <ProjectReference Include="../EMI/EMI.Generator/EMI.Generator.csproj"
                      OutputItemType="Analyzer" ReferenceOutputAssembly="false" />
  </ItemGroup>
</Project>
```

Ссылку на анализатор ставьте в каждом проекте, **объявляющем** RPC. Для отдельного модуля вынесите интерфейс, типы и анализатор в библиотеку, а в приложении используйте её сгенерированный класс. Для вызовов `Packager.Create<T>()` и явных `[assembly: PackRoot(...)]` добавьте аналогичную ссылку на `SmartPackager/SmartPackager.Generator/SmartPackager.Generator.csproj`. Для параметров RPC генератор EMI выводит корни сам.

<a id="packages"></a>
## Локальные NuGet-пакеты

Выполните команды из каталога, где рядом лежат репозитории `EMI` и `SmartPackager`. Для [первого вызова](../README.md#первый-вызов) достаточно трёх пакетов. SDK .NET 10 создаст локальный источник `feed` рядом с репозиториями.

```powershell
dotnet pack SmartPackager/SmartPackager/SmartPackager.csproj -c Release -o ./feed
dotnet pack EMI/EMI/EMI.csproj -c Release -o ./feed
dotnet pack EMI/EMI.NetTCP/EMI.NetTCP.csproj -c Release -o ./feed
dotnet new console -f net10.0 -o Arena.Game
dotnet add Arena.Game/Arena.Game.csproj package EMI --version 8.0.0 --source ./feed
dotnet add Arena.Game/Arena.Game.csproj package EMI.NetTCP --version 8.0.0 --source ./feed
```

Скопируйте `Program.cs` из README и выполните `dotnet run -c Release --project Arena.Game`. Для остальных модулей соберите дополнительные пакеты из того же каталога.

```powershell
foreach ($name in 'EMI.NetUDP','EMI.NetStream','EMI.Batching','EMI.Replication','EMI.Steam') {
    dotnet pack "EMI/$name/$name.csproj" -c Release -o ./feed
    if ($LASTEXITCODE) { throw $name }
}
```

Для существующего проекта укажите путь к `feed` в `NuGet.Config` приложения или передайте `--source` при восстановлении. Если вы переходите со ссылок на проекты, замените их ссылками на пакеты.

```xml
<ItemGroup>
  <PackageReference Include="EMI" Version="8.0.0" />
  <PackageReference Include="EMI.NetTCP" Version="8.0.0" />
</ItemGroup>
```

Пакет `EMI` включает свой анализатор, транзитивная зависимость `SmartPackager` предоставляет сериализацию. Если приложению нужны собственные корни вне RPC, добавьте прямой `PackageReference` на `SmartPackager` версии `4.0.0`. При проверке заново собранного пакета той же версии используйте новый локальный `globalPackagesFolder`. NuGet может использовать старую копию из кэша.

## Один сервер, несколько входов

В [примере из README](../README.md#первый-вызов) подключите пакет `EMI.NetUDP` и добавьте `using EMI.NetUDP;`. Замените фрагмент от `await using var server` до `server.Start(address);` следующим кодом. Сохраните `scores`, `network`, `limit` и остальную часть примера, включая `server.Accept` после подключения клиента.

```csharp
var options = new NetworkOptions { PingMode = PingMode.Basic };
await using var server = new Server(network, options,
    new ServerOptions { MaxHandshakes = 16, MaxPerSource = 2, MaxConnectionsPerSource = 8 });
using var common = IArenaRpc.Share(server,
    (playerId, _) => Task.FromResult(scores.GetValueOrDefault(playerId)));
using var udp = server.Listen(NetUDPService.Service, address, "udp");
using var tcp = server.Listen(NetTCPService.Service, address, "tcp");
```

Для проверки UDP замените `new Client(NetTCPService.Service, network)` на `new Client(NetUDPService.Service, network)`. В обоих случаях клиент получит `1200`. После `Accept` транспорт доступен через `peer.Peer.Transport`, источник через `peer.Peer.Source`. Приложение вызывает `Accept` в цикле и завершает его при отмене или остановке сервера. Каждый вызов возвращает одно готовое соединение из общей очереди. Закрытие конкретного `Listener` прекращает приём на нём. Уже принятые соединения принадлежат серверу. Завершайте сервер через `await server.StopAsync()` или `await using`.

`MaxPerSource` ограничивает одновременные согласования от одного источника на входе с данным именем. `MaxConnectionsPerSource` учитывает открывающиеся и уже активные сеансы одного источника на всех входах сервера. По умолчанию второй лимит равен `int.MaxValue`. Игроки за общим NAT могут иметь один адрес. Для внешнего транспорта источником служит `IMessageLink.Identity`.

В `ServerOptions.Admit` проверяйте право открыть сеанс, в игровом протоколе проверяйте учётную запись и разрешения на операции. Не используйте `Client.Id` как постоянный номер игрока. При смене транспорта создайте новый `Client` и восстановите привязки. Ожидающие запросы по прежнему соединению завершаются ошибкой.

### Повторное подключение

После отказа или разрыва исходящего сеанса `await client.ReconnectAsync(configure: next => { /* привязки и события */ }, cancellationToken: token)` возвращает новый `Client`. Транспорт, адрес, конфигурация и настройки сохраняются. Делегат вызывается до подключения. Заново создайте прокси, пройдите игровую авторизацию и подключите получателей реплик. Ожидания, разрешения, события и привязки старой сессии не переносятся. Повтор при отказе транспорта завершается `IOException`, ошибку согласования EMI передаёт вызывающему коду. Интервал и число попыток определяет приложение.

### Внешний канал

Для платформенного канала реализуйте [`EMI.Network.IMessageLink`](../EMI/Network/ExternalTransport.cs). Передайте в `ExternalTransport(connect, listen)` фабрику исходящей связи и функцию, которая передаёт каждую входящую связь в полученный callback и возвращает `IDisposable` для остановки приёма. Для одностороннего применения можно передать `null` вместо ненужной фабрики. С готовым транспортом используйте те же `Client`, `Listen`, `Accept` и проверку контрактов. [Тестовый канал](../Test.SyncInterface/Channel.cs) показывает минимальную реализацию.

`Start` получает обработчики целого сообщения и отключения. Укажите верный предел `MaxMessage` и стабильный идентификатор удалённого узла. Завершайте `SendAsync`, когда транспорт закончил читать переданную память. Если канал оставляет данные у себя дольше, скопируйте их. Порядок запуска RPC задаётся контрактом EMI.


<a id="checks"></a>
## Проверка двух процессов

На Windows x64 установите .NET 10 SDK и инструменты компоновки C++ для NativeAOT. Приоритет скорости задаёт **итоговое приложение**. В исполняемые проекты клиента и сервера добавьте настройку, которую используют нативные пробы EMI.

```xml
<PropertyGroup>
  <OptimizationPreference>Speed</OptimizationPreference>
</PropertyGroup>
```

Для отдельной публикации можно передать `-p:OptimizationPreference=Speed` команде `dotnet publish`. Библиотеки и NuGet-пакеты не устанавливают её потребителю. Настройка не включает NativeAOT сама по себе и не меняет формат пакета. Сравните время выполнения и размер файла на своей платформе.

Из корня EMI выполните следующие команды.

```powershell
dotnet build EMI.sln -c Release
dotnet test EMI.sln -c Release --no-build
dotnet tools/ContractChecks/bin/Release/net10.0/ContractChecks.dll
foreach ($side in 'Server','Client') {
    dotnet publish "tools/Probe.$side/Probe.$side.csproj" -c Release -r win-x64 -p:PublishAot=true
    if ($LASTEXITCODE) { throw $side }
}
./tools/Test-Peers.ps1 -Calls 3000
./tools/Test-Modules.ps1
```

`Test-Peers.ps1` запускает восемь пар TCP/UDP × JIT/NativeAOT на разных портах. Он сверяет размер тела `Move`, ответ со строкой и массивом, число вызовов и причину закрытия. Для запуска только под JIT добавьте `-JitOnly`. Скрипты запускают процессы на loopback. Нужен свободный диапазон портов начиная с `-Port`.

`Test-Modules.ps1` публикует отдельные каталоги для обычной сборки, диагностического сервера и варианта `-p:Lobby=true`. Без лобби проверяются список зависимостей и три метода. С лобби ожидаются четыре. При несовпадении обе стороны сообщают `ContractMismatch` до первого игрового вызова. В выводе каждой программы рядом с `localHash` есть [локальный список контрактов](api-reference.md#диагностика-contractmismatch). В вариантах с одинаковым набором из четырёх методов проверяется изменение ширины вложенного поля, имени поля, имени контракта, версии кодека или адаптера, значений перечисления и порядка однотипных аргументов. При совпадении схем выполняется обратная передача вложенного значения через `ILobby.Join`. Для повторного запуска после публикации есть `-SkipBuild`.

Для измерений собирайте исходники целиком с `-p:EmiProfile=true`. Обычная и диагностическая сборки совместимы между собой. Выделите для диагностических результатов свой каталог через `--artifacts-path`, чтобы не смешать DLL на одной стороне.

```powershell
dotnet test Test.SyncInterface/Test.SyncInterface.csproj -c Release -p:EmiProfile=true --artifacts-path ../profile
```

## Переход с 7.1

Обновите оба конца соединения. В 7.1 `OnlyClient` и `OnlyServer` обозначали отправителя. В предварительных сборках 8.0 имена уже обозначали получателя. Для этих сборок старые атрибуты остались с прежней семантикой 8.0 и предупреждением. При переносе из 7.1 следуйте таблице ниже.

| Было в 7.1 | Действие при переходе |
| --- | --- |
| `EMI.NetTCPV3` | Используйте `EMI.NetTCP` и `NetTCPService.Service`. Крупные сообщения по-прежнему разбиваются на части. |
| `EMI.NetUDPv2` | Используйте `EMI.NetUDP` и `NetUDPService.Service`. Старую одноимённую реализацию UDP заменил транспорт из ветки v2. Обновите оба конца соединения. |
| `Indicator.Func`, `FuncOut` | Одна команда оформляется как интерфейс с `[RpcContract]`. Используйте `NetworkConfiguration.Create(IChatRpc.Module)` и `IChatRpc.Share(server, text => Console.WriteLine(text))`. Отдельного реестра индикаторов в 8.0 нет. |
| Отдельный SyncInterface и генерация IL | Добавьте анализатор EMI. Для совместимых контрактов прокси реализует исходный интерфейс. Подставляемые сервером `Client`, сессия и контекст в вызове прокси отсутствуют. |
| `[OnlyClient]` на отправителе 7.1 | Замените на `[ToServer]`. Отправляет клиент, исполняет сервер. |
| `[OnlyServer]` на отправителе 7.1 | Замените на `[ToClient]`. Отправляет сервер, исполняет клиент. |
| Ожидание вызова | `void` завершает локальную постановку, `[OneWay] Task` ждёт отправку транспортом, `Task` ждёт подтверждение обработчика, `Task<T>` возвращает ответ. По умолчанию доставка гарантированная со свободным порядком запуска. Для упорядочивания задайте `[Ordered]`. |
| Файловый каталог по числовому ключу | Передавайте клиенту `files.Address` типа `RpcAddress`. После снятия привязки получите свежий адрес. |
| Много реализаций одного метода | Разнесите экземпляры по ключам. Сохраняйте `RpcBinding` и сообщайте актуальный `Address` через игровой контракт. Для массовой отправки используйте `Broadcast`. |
| `HeadlessHandler` | Реализуйте `IMessageLink` и подключите `ExternalTransport` либо передавайте собственные пакеты через `SendPacketAsync` и `PacketReceived`. |
| Отдельный отладчик и серверный мост | Подключитесь к `Warning`, `LocalError`, `Disconnected` и журналу. Для подробной статистики используйте `NetworkProfiler` в диагностической сборке. |
| Сериализация 3.x | Пересоберите типы с генератором 4.0. Существующие файлы 3.x требуют отдельного чтения старой библиотекой. Автоматического преобразования нет. |

[API](api-reference.md) · [Протокол и ограничения](architecture.md) · [Интеграция Steam](steam.md) · [Результаты измерений](release-benchmarks.md) · [Что проверено](verification.md)
