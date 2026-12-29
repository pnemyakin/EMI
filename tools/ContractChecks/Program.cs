using EMI.Generator;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using SmartPackager.Generator;

var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
    .Select(p => MetadataReference.CreateFromFile(p)).ToArray();
const string Header = """
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using EMI;
    using EMI.NGC;
    using EMI.Replication;
    using SmartPackager;
    """;
int count = 0;
async Task<string> Check(string name, string input, string? expected = null, bool reverse = false, string? baseline = null)
{
    var tree = CSharpSyntaxTree.ParseText(Header + "\n" + input, path: name + ".cs");
    var compilation = CSharpCompilation.Create("Example", [tree], references,
        new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, optimizationLevel: OptimizationLevel.Release));
    IIncrementalGenerator[] generators = [new PackGenerator(), new ContractGenerator(), new ReplicaGenerator()];
    if (reverse) Array.Reverse(generators);
    GeneratorDriver driver = CSharpGeneratorDriver.Create(generators.Select(g => g.AsSourceGenerator()));
    if (baseline != null) driver = driver.AddAdditionalTexts([new RpcBaseline(baseline)]);
    driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
    var result = driver.GetRunResult();
    if (result.Results.Any(r => r.Exception != null)) throw new InvalidOperationException(string.Join("\n", diagnostics));
    var analyzer = await output.WithAnalyzers([new BorrowedPayloadAnalyzer(), new LateCallAnalyzer()]).GetAnalyzerDiagnosticsAsync();
    using var dll = new MemoryStream();
    var emit = output.Emit(dll);
    var errors = diagnostics.Concat(analyzer).Concat(emit.Diagnostics)
        .Where(d => d.Severity is DiagnosticSeverity.Error or DiagnosticSeverity.Warning).ToList();
    bool success = expected == null ? errors.Count == 0 :
        errors.Any(d => expected.Split('|').Contains(d.Id) && (d.Location.SourceTree == tree || d.Id == "SP4002"));
    if (!success || errors.Any(d => d.Id is "AD0001" or "CS8785"))
        throw new Exception($"{name}: expected {expected}, got {string.Join("\n", errors)}");
    ++count;
    Console.WriteLine($"PASS {name} {expected}");
    return string.Join("\n", result.GeneratedTrees.Select(t => t.ToString()).Order(StringComparer.Ordinal));
}

foreach (var (name, method) in new (string, string)[]
{
    ("SyncResult", "int Read();"),
    ("ReplyFast", "[Fast] Task<int> Read();"),
    ("ReplyLatest", "[Latest] Task Update();"),
    ("OrderedFast", "[Ordered, Fast] void Move();"),
    ("OrderedLatest", "[Ordered, Latest] void Move();"),
    ("InvalidSend", "[OneWay] Task<int> Read();"),
    ("InvalidVoid", "[OneWay] void Move();"),
    ("Direction", "[ToServer, ToClient] Task Set();"),
    ("Ref", "void Set(ref int value);"),
    ("Ambiguous", "void Set(Client first, Client second);"),
    ("Generic", "void Set<T>(T value);"),
    ("LocalOverloads", "void Move(int x); void Move(Client c, int x);"),
    ("Position", "Task Set(CancellationToken token, int x);"),
    ("Unscoped", "void Inspect(RpcBytes bytes);"),
    ("AsyncInput", "Task Inspect(scoped RpcBytes bytes);"),
    ("Owned", "Task Inspect(int n, OwnedBlock bytes);")
})
    await Check(name, $"[RpcContract] public interface IGame {{ {method} }}", "EMI8001");
await Check("AsyncVoidHandler", """
    [RpcContract] public interface IChat { void Say(string body); }
    public class C { void Run(Server s) => IChatRpc.Share(s, async value => await Task.Yield()); }
    """, "EMI8004");
await Check("NoGroupRequest", """
    [RpcContract] public interface IChat { void Say(string body); Task<int> Read(); }
    public class C { void Run(Client c) => IChatRpc.Broadcast([c]).Read(); }
    """, "CS1061");
await Check("RemoteSurface", """
    public enum Weather { Clear, Water }
    public interface IView { Task State(int block = 1); }
    [RpcContract] public interface IGame : IView
    {
        void Render(params int[] values);
        Task<int> Total(int w = 3, params int[] values);
        Task<int> Load(int c, CancellationToken body);
        Task Detail(Weather weather = Weather.Water, float a = 0.1f, char b = 'x',
            decimal price = 3.14m, double factor = double.PositiveInfinity, string @class = "default");
    }
    public class C { public async Task Use(Client c)
    {
        var p = IGameRpc.Remote(c);
        IGame item = p;
        p.Render(1, 2, 3);
        await item.Detail();
        await p.Detail(@class:"name");
        await p.Load(c: 1, body: default);
        await p.State(block: 3);
        await p.Total();
        await p.Total(1, 2, 3);
        await p.Total(1, [1,2], default);
    } }
    """);
await Check("AliasDirection", "[RpcContract] public interface ISend { [OnlyClient, ToServer] Task Run(); }", "EMI8001");
await Check("InheritedCaller",
    "public interface IBase { void Run(Client c); } [RpcContract] public interface IGame : IBase { void Run(); }", "EMI8001");
await Check("SelectedFields", """
    [ReplicaState] public sealed partial class Hero {
        [Replicated, PackRange(0, ushort.MaxValue)] public partial int HP { get; set; }
        [Replicated] public partial string Name { get; private set; } = "";
        [Replicated] public partial float X { get; set; }
        public string Ignored;
    }
    public static class Demo {
        public static void Start(Server server, Client client) {
            var schema = Hero.CreateSchema("hero", Packager.Create<int>());
            using var host = schema.Host(server);
            using var receiver = schema.Receiver(client);
            var hero = new Hero();
            var id = host.ReplicateModel(1, hero);
            hero.HP = 42;
            host.MarkDirty(id, Hero.Fields.X | Hero.Fields.HP);
        }
    }
    """);
await Check("ProjectionBoundary", "[ReplicaState] public partial class C { " +
    string.Join(" ", Enumerable.Range(0, 64).Select(i => $"[Replicated] public partial int P{i} {{ get; set; }}")) +
    " } public class Use { public const ulong Last = C.Fields.P9; }");
await Check("ProjectionAcrossParts", """
    [ReplicaState] public partial class Hero {
        [Replicated] public required partial string Title { get; set; }
        [Replicated] public virtual partial int Score { get; protected set; }
    }
    public partial class Hero {
        [Replicated] public partial float @event { get; set; }
    }
    """);
await Check("BadProjectionRange",
    "[ReplicaState] public partial class C { [Replicated, PackRange(6,1)] public partial int P { get; set; } }", "SP4001");
await Check("ManualFields", """
    [ReplicaState] public partial class Data
    {
        [Replicated(Manual = true)] public int X, Y;
        [Replicated(Manual = true), PackRange(0, 100)] public int HP { get; set; }
        [Replicated(Manual = true)] public int Total => X + Y;
        public int Local;
    }
    public static class Use
    {
        public static void Move(ReplicaHost<int, Data.NetworkState> host)
        {
            var model = new Data();
            var id = host.ReplicateModel(0, model);
            model.X = 42;
            host.MarkDirty(id, Data.Fields.X | Data.Fields.Total);
            _ = Data.Fields.Y;
        }
    }
    """);
await Check("AutomaticField", "[ReplicaState] public partial class C { [Replicated] public int Health; }", "EMI8002");
await Check("UnmarkedManual", "public partial class C { [Replicated(Manual = true)] public int HP; }", "EMI8002");
await Check("StaticField", "[ReplicaState] public partial class C { [Replicated(Manual = true)] public static int Health; }", "EMI8002");
await Check("EmptyProjection", "[ReplicaState] public partial class Empty { }", "EMI8002");
await Check("OversizeProjection", "[ReplicaState] public partial class C { " +
    string.Join(" ", Enumerable.Range(0, 65).Select(i => $"[Replicated] public partial int P{i} {{ get; set; }}")) + " }", "EMI8002");
await Check("BorrowedProjection", "[ReplicaState] public partial class C { [Replicated] public partial RpcBytes Bytes { get; set; } }", "EMI8002");
await Check("ReservedProjection", "[ReplicaState] public partial class C { [Replicated] public partial int Fields { get; set; } }", "EMI8002");
await Check("InvalidStorage", "public class C { [Replicated] public int Value { get; set; } }", "EMI8002");
await Check("UnsupportedDto", "[RpcContract] public interface IGame { void Use(object item); }", "SP4001");
await Check("Field", "public class C { public RpcBytes Value; }", "CS8345");
await Check("Capture", "public class C { public void F(scoped RpcBytes b) { Action a = () => Console.WriteLine(b.Span.Length); } }", "CS9108");
await Check("Return", "public class C { public ReadOnlySpan<byte> F(scoped RpcBytes b) => b.Span; }", "CS8352|CS8347");
await Check("Await", "public class C { public async Task F(scoped RpcBytes b) { await Task.Yield(); Console.WriteLine(b.Span.Length); } }", "CS4007|CS4012");
await Check("LeakedInput", """
    [RpcContract] public interface IGame { void Use(RawBuffer b); }
    public class C : IGame { public Memory<byte> Saved; public void Use(RawBuffer b) { Saved = b.Memory; } }
    """, "EMI8003");
await Check("CopiedInput", """
    [RpcContract] public interface IGame { void Use(RawBuffer b); }
    public class C : IGame { public Memory<byte> Saved; public void Use(RawBuffer b) { Saved = b.Span.ToArray(); } }
    """);
const string legal = """
    [assembly: PackRoot(typeof(Data), "State")]
    public struct Data { public int Value; }
    public interface IBase { void Move(int id, float x, float y, float z); }
    [RpcContract] public interface IGame : IBase
    {
        void Move(Data data);
        [OneWay, Fast] Task Set(Data state);
        void Inspect(scoped RpcBytes bytes);
        Task<Data> Echo(Data data, Client caller, CancellationToken token);
    }
    """;
string standard = await Check("PackFirst", legal);
string reversed = await Check("ContractsFirst", legal, reverse: true);
if (standard != reversed || !standard.Contains("block.Slice(12)", StringComparison.Ordinal) ||
    standard.Contains("NetworkProfiler", StringComparison.Ordinal)) throw new Exception("Different output, missing fixed offset or profiler in Release");
var layout = await Check("StaticLayout", """
    public struct Point { public short X, Y; }
    public struct Region { public int Id; public Point Origin; }
    public sealed class Tile { public int[] Data; public string Name; }
    [RpcContract] public interface IMap
    {
        Task<Region> Fixed(int key, Region region, bool visible);
        Task<Tile> Change(int key, Region start, Tile tile, Point end, int flags);
        Task<bool> IsSame(Tile first, Tile second);
        Task<bool> SharesData(Tile tile, int[] data);
    }
    """);
if (!layout.Contains("block.Length != 13") || !layout.Contains("Wire.WriteBlock") ||
    !layout.Contains("Wire.ReadBlock") || !layout.Contains("block = w.Take(12)") ||
    !layout.Contains("block = r.Take(8)") || !layout.Contains("Wire.SizeTree") ||
    !layout.Contains("Wire.WriteTree") || !layout.Contains("Wire.ReadTree"))
    throw new Exception("Missing fixed argument span, nested block or independent payload");
static string Proxy(string code, string name) =>
    CSharpSyntaxTree.ParseText(code).GetRoot().DescendantNodes()
        .OfType<Microsoft.CodeAnalysis.CSharp.Syntax.MethodDeclarationSyntax>()
        .Single(m => m.Identifier.ValueText == name && m.ExplicitInterfaceSpecifier == null &&
            m.Parent is Microsoft.CodeAnalysis.CSharp.Syntax.ClassDeclarationSyntax owner &&
            owner.Identifier.ValueText.EndsWith("Proxy", StringComparison.Ordinal)).ToString();
if (Proxy(layout, "Fixed").Contains("new WireWriter") || !Proxy(layout, "Change").Contains("Wire.WriteTree") ||
    Proxy(layout, "IsSame").Contains("Wire.WriteTree") || Proxy(layout, "SharesData").Contains("Wire.WriteTree"))
    throw new Exception("The proxy did not account for all arguments when choosing an encoding");
var notifications = await Check("NotificationBodies", """
    [RpcContract] public interface ICommands
    {
        void Arguments0();
        void Arguments1(int Arguments1, int payload, int _endpoint, int arg0);
        void Arguments2(scoped RpcBytes body);
    }
    """);
if (!notifications.Contains("readonly ref struct") || !notifications.Contains("global::EMI.IRpcBody") ||
    !notifications.Contains("return checked(16)") || !notifications.Contains("block.Slice(12)") ||
    !Proxy(notifications, "Arguments1").Contains("_endpoint.Notify(") || notifications.Contains(".Rent("))
    throw new Exception("Notification bodies must stay typed, scoped and free of temporary payloads");
var independent = await Check("StandaloneRpc", """
    public sealed class Item { public int[] Data; public string Name; }
    [RpcContract] public interface IStore { Task<Item> Echo(Item value); Task<string> Label(string key); }
    """);
if (!independent.Contains("Wire.WriteTree") || !independent.Contains("Wire.ReadTree") ||
    independent.Contains(".Register(") || independent.Contains(".Begin(") || independent.Contains(".Begin<") ||
    Proxy(independent, "Label").Contains("MeasureContext c"))
    throw new Exception("Unused graph operations in an independent RPC contract");
await Check("MixedNotification", """
    public sealed class Dto
    {
        public System.Collections.Generic.Dictionary<string, decimal> Balances;
        [PackVarInt] public int[] Ids;
    }
    [RpcContract] public interface IMotion
    {
        void Move([RpcArgument("x")] float horizontal, [RpcArgument("y")] float vertical, Dto data);
        void Patch(int id, string name, float ratio, Dto data, long revision);
        void Borrow(int id, scoped RpcBytes body, long revision);
        [Ordered] void Queue(int id, string name);
    }
    """);
await Check("DuplicateArgumentRoles", """
    [RpcContract] public interface IGame { void Move(float x, [RpcArgument("x")] float y); }
    """, "EMI8001");
const string conversions = """
    [assembly: PackRoot(typeof(Cell), "Position")]
    public readonly record struct Cell(int Id);
    [PackAs<Cell, ushort>(version: 2)]
    public static class Format
    {
        public static ushort ToWire(Cell v) => checked((ushort)v.Id);
        public static Cell FromWire(ushort v) => new(v);
    }
    [RpcContract] public interface IGame { Task<Cell> Echo(Cell value); }
    """;
const string localCodec = """
    public static class Use
    {
        public static byte[] Encode(Cell value) => Packager.Pack(value);
        public static byte[] Save(int[] values) => Packager.Pack(values);
    }
    """;
static string ContractBaseline(string generated) =>
    string.Join("\n", generated.Split('\n').SkipWhile(s => s != "// EMI contract baseline v1")
        .TakeWhile(s => s.StartsWith("// ", StringComparison.Ordinal))) + "\n";
string mapped = await Check("PackAs", conversions);
string profile = ContractBaseline(mapped);
if (!profile.Contains("as:global::Cell:global::Format:2") || !profile.Contains("size=2"))
    throw new Exception("RPC manifest must include the adapter and its width");
var withLocal = await Check("InferredLocalCodec", conversions + "\n" + localCodec, baseline: profile);
if (withLocal != await Check("InferredReverse", conversions + "\n" + localCodec, reverse: true, baseline: profile))
    throw new Exception("Adapter selection depends on generator order");
await Check("AdapterChanged", conversions.Replace("version: 2", "version: 3"), "SP4002", baseline: profile);
await Check("InvalidAdapter", conversions.Replace("FromWire", "FromBytes"), "SP4001");
const string body = """
    [assembly: PackRoot(typeof(Route), "SaveRoute")]
    public struct Step { [PackRange(0, 255)] public int Distance; }
    public sealed class Route
    {
        public readonly Step First;
        public Route(Step first) => First = first;
    }
    [PackBody<Route>(version: 4, lifetime: PayloadLifetime.Independent)]
    public static class RouteCodec
    {
        public static int Measure(ref MeasureContext c, Route v, WireCodec<Step> step) => step.FixedSize;
        public static void Write(ref WireWriter w, Route v, WireCodec<Step> step) => step.Write(ref w, v.First);
        public static Route Read(ref WireReader r, WireCodec<Step> step) => new Route(step.Read(ref r));
    }
    [RpcContract] public interface IRoute { Task<Route> Swap(Route route); }
    """;
string route = await Check("PackBody", body);
string routeBaseline = ContractBaseline(route);
if (!routeBaseline.Contains("body:global::Route:global::RouteCodec:4:create") ||
    !routeBaseline.Contains("PackRange:v1:int:0:255:1") ||
    route != await Check("BodyReverse", body, reverse: true, baseline: routeBaseline))
    throw new Exception("PackBody must expose its format and dependencies independent of generator order");
await Check("BodyVersion", body.Replace("version: 4", "version: 5"), "SP4002", baseline: routeBaseline);
await Check("BodyChild", body.Replace("0, 255", "0, 256"), "SP4002", baseline: routeBaseline);
await Check("BodyMissingReader", body.Replace("Route Read(", "Route Load("), "SP4001");
// The proxy does not exist when SmartPackager first binds the argument.
const string proxyConsumer = """
    public static class Use
    {
        public static async Task<byte[]> Save(Client client, Route route)
        {
            var received = await IRouteRpc.Remote(client).Swap(route);
            return Packager.Pack(received);
        }
    }
    """;
string projected = body[body.IndexOf("public struct Step", StringComparison.Ordinal)..] + "\n" + proxyConsumer;
string afterRpc = await Check("BodyAfterRpc", projected);
if (!afterRpc.Contains("typeof(T) == typeof(global::Route)") ||
    afterRpc != await Check("BodyAfterRpcReverse", projected, reverse: true))
    throw new Exception("PackBody did not supply the local codec for the proxy result");
string plain = projected.Remove(projected.IndexOf("[PackBody", StringComparison.Ordinal),
    projected.IndexOf("[RpcContract", StringComparison.Ordinal) - projected.IndexOf("[PackBody", StringComparison.Ordinal));
await Check("MissingAfterRpc", plain, "SP4001");
string typed = await Check("ExplicitTypeAfterRpc", plain.Replace("Packager.Pack(received)", "Packager.Pack<Route>(received)"));
if (!typed.Contains("typeof(T) == typeof(global::Route)")) throw new Exception("Explicit Pack<Route> lost its codec");
await Check("TypedLocalAfterRpc", plain.Replace("var received", "Route received"));
await Check("RequestedAfterRpc", plain.Replace("var received", "Packager.Create<Route>(); var received"));
await Check("NamedRootAfterRpc", "[assembly: PackRoot(typeof(Route), \"Saved\")]\n" + plain);
static string ViaHelper(string program) => program.Replace("public static async", """
    static byte[] Serialize<T>(T value) => Packager.Pack(value);
    public static async
    """).Replace("return Packager.Pack(received);", "Serialize(1); return Serialize(received);");
await Check("BodyThroughHelperAfterRpc", ViaHelper(projected));
await Check("MissingThroughHelperAfterRpc", ViaHelper(plain), "SP4001");
await Check("ValueAdapterAfterRpc", conversions[conversions.IndexOf("public readonly", StringComparison.Ordinal)..] + "\n" +
    proxyConsumer.Replace("Route route", "Cell route").Replace("IRouteRpc", "IGameRpc").Replace(".Swap(", ".Echo("));
await Check("RawCodecAfterRpc", """
    [assembly: PackCodec(typeof(Route), typeof(RawCodec), 1, 4)]
    public static class RawCodec
    {
        public static void Write(ref WireWriter w, Route value) => w.Int32(value.First.Distance);
        public static Route Read(ref WireReader r) => new(new Step { Distance = r.Int32() });
    }
    """ + plain);
const string stamped = """
    public enum Tool { Bow = 1, Sword = 2 }
    [RpcContract] public interface IGame { void Move(float x, float y, Tool tool); }
    """;
string original = await Check("RoleBaseline", stamped);
string baseline = ContractBaseline(original);
await Check("StableArgumentRoles", stamped.Replace("float x", "[RpcArgument(\"x\")] float horizontal"), baseline: baseline);
await Check("SwappedRoles", stamped.Replace("float x, float y", "float y, float x"), "SP4002", baseline: baseline);
await Check("RenumberedEnum", stamped.Replace("Bow = 1", "Bow = 3"), "SP4002", baseline: baseline);
await Check("RemovedLastRpc", "public class NoContracts { }", "SP4002", baseline: baseline);
Console.WriteLine($"PASS {count} compiler checks");

sealed class RpcBaseline(string text) : AdditionalText
{
    public override string Path => "sample.emibaseline";
    public override Microsoft.CodeAnalysis.Text.SourceText GetText(CancellationToken token = default) =>
        Microsoft.CodeAnalysis.Text.SourceText.From(text, System.Text.Encoding.UTF8);
}
