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

Ссылку на анализатор ставьте в каждом проекте, **объявляющем** RPC. Для отдельного модуля вынесите интерфейс, типы и анализатор в библиотеку, а в приложении используйте её сгенерированный класс. Для явных `[assembly: PackRoot(...)]` добавьте аналогичную ссылку на `SmartPackager/SmartPackager.Generator/SmartPackager.Generator.csproj`. Для параметров RPC генератор EMI выводит корни сам.

<a id="packages"></a>
## Локальные NuGet-пакеты

В каталоге `EMI` выполните команды ниже. Каталог `feed` станет локальным источником. Сборка решения и IP-транспорты обходятся без Steamworks.NET и Syncfusion.

```powershell
dotnet pack ../SmartPackager/SmartPackager/SmartPackager.csproj -c Release -o ../feed
foreach ($name in 'EMI','EMI.NetTCP','EMI.NetUDP','EMI.NetStream','EMI.Batching','EMI.Replication','EMI.Steam') {
    dotnet pack "$name/$name.csproj" -c Release -o ../feed
    if ($LASTEXITCODE) { throw $name }
}
```

Укажите путь к `feed` в `NuGet.Config` приложения или передайте `--source` при восстановлении. Для примера из README замените `ItemGroup` со ссылками на проекты следующей группой.

```xml
<ItemGroup>
  <PackageReference Include="EMI" Version="8.0.0" />
  <PackageReference Include="EMI.NetTCP" Version="8.0.0" />
</ItemGroup>
```

Пакет `EMI` включает свой анализатор, транзитивная зависимость `SmartPackager` предоставляет сериализацию. Если приложению нужны собственные корни вне RPC, добавьте прямой `PackageReference` на `SmartPackager` версии `4.0.0`. При проверке заново собранного пакета той же версии используйте новый локальный `globalPackagesFolder`. NuGet может использовать старую копию из кэша.

## Один сервер, несколько входов

После создания `network` из примера подключите `EMI.NetUDP`, импортируйте `EMI.NetUDP` и `EMI.NetTCP`. Зарегистрируйте общие контракты до старта.

```csharp
var options = new NetworkOptions { PingMode = PingMode.Basic };
await using var server = new Server(network, options,
    new ServerOptions { MaxHandshakes = 16, MaxPerSource = 2 });
using var common = IArenaRpc.Share(server, new Arena());
using var udp = server.Listen(NetUDPService.Service, "127.0.0.1#45270", "udp");
using var tcp = server.Listen(NetTCPService.Service, "127.0.0.1#45270", "tcp");
Client player = await server.Accept(limit.Token);
Console.WriteLine($"{player.Id} {player.Peer.Transport} {player.Peer.Source}");
```

Здесь `limit` — источник отмены из примера. Приложение вызывает `Accept` в цикле и завершает его при отмене или остановке сервера. Каждый вызов возвращает одно готовое соединение из общей очереди. Закрытие конкретного `Listener` прекращает приём на нём. Уже принятые соединения принадлежат серверу. Завершайте сервер через `await server.StopAsync()` или `await using`.

В `ServerOptions.Admit` проверяйте право открыть сеанс, в игровом протоколе проверяйте учётную запись и разрешения на операции. Не используйте `Client.Id` как постоянный номер игрока. При смене транспорта создайте новый `Client` и восстановите привязки. Ожидающие запросы по прежнему соединению завершаются ошибкой.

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

`Test-Modules.ps1` публикует отдельные каталоги для обычной сборки, диагностического сервера и варианта `-p:Lobby=true`. Без лобби проверяются список зависимостей и три метода. С лобби ожидаются четыре. При несовпадении обе стороны сообщают `ContractMismatch` до первого игрового вызова. В выводе каждой программы рядом с `localHash` есть [локальный список контрактов](api-reference.md#диагностика-contractmismatch). В вариантах с одинаковым набором из четырёх методов проверяется изменение ширины вложенного поля, имени поля, имени контракта и версии кодека. При совпадении схем выполняется обратная передача вложенного значения через `ILobby.Join`. Для повторного запуска после публикации есть `-SkipBuild`.

Для измерений собирайте исходники целиком с `-p:EmiProfile=true`. Обычная и диагностическая сборки совместимы между собой. Выделите для диагностических результатов свой каталог через `--artifacts-path`, чтобы не смешать DLL на одной стороне.

```powershell
dotnet test Test.SyncInterface/Test.SyncInterface.csproj -c Release -p:EmiProfile=true --artifacts-path ../profile
```

## Переход с 7.1

| Было в 7.1 | Действие при переходе |
| --- | --- |
| `EMI.NetTCPV3` | Используйте `EMI.NetTCP` и `NetTCPService.Service`. Крупные сообщения по-прежнему разбиваются на части. |
| `EMI.NetUDPv2` | Используйте `EMI.NetUDP` и `NetUDPService.Service`. Старую одноимённую реализацию UDP заменил транспорт из ветки v2. Обновите оба конца соединения. |
| `Indicator.Func`, `FuncOut`, отдельный SyncInterface, IL-генерация | Опишите методы публичным `[RpcContract]`, добавьте модуль в `NetworkConfigurationBuilder` и привяжите реализацию. Сопоставьте ожидаемый момент завершения с [видом метода](api-reference.md). |
| Много реализаций одного метода | Разнесите экземпляры по ключам. Сохраняйте `RpcBinding` и сообщайте актуальный `Address` через игровой контракт. Для массовой отправки используйте `Broadcast`. |
| `HeadlessHandler` | Реализуйте `IMessageLink` и подключите `ExternalTransport` либо передавайте собственные пакеты через `SendPacketAsync` и `PacketReceived`. |
| Отдельный отладчик и серверный мост | Подключитесь к `Warning`, `LocalError`, `Disconnected` и журналу. Для подробной статистики используйте `NetworkProfiler` в диагностической сборке. |
| Сериализация 3.x | Пересоберите типы с генератором 4.0. Существующие файлы 3.x требуют отдельного чтения старой библиотекой. Автоматического преобразования нет. |

[API](api-reference.md) · [Протокол и ограничения](architecture.md) · [Интеграция Steam](steam.md) · [Результаты измерений](measurements.md) · [Что проверено](verification.md)
