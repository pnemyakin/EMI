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
async Task<string> Check(string name, string input, string? expected = null, bool reverse = false)
{
    var tree = CSharpSyntaxTree.ParseText(Header + "\n" + input, path: name + ".cs");
    var compilation = CSharpCompilation.Create("Example", [tree], references,
        new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, optimizationLevel: OptimizationLevel.Release));
    IIncrementalGenerator[] generators = [new PackGenerator(), new ContractGenerator(), new ReplicaGenerator()];
    if (reverse) Array.Reverse(generators);
    GeneratorDriver driver = CSharpGeneratorDriver.Create(generators.Select(g => g.AsSourceGenerator()));
    driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics);
    var result = driver.GetRunResult();
    if (result.Results.Any(r => r.Exception != null)) throw new InvalidOperationException(string.Join("\n", diagnostics));
    var analyzer = await output.WithAnalyzers([new BorrowedPayloadAnalyzer()]).GetAnalyzerDiagnosticsAsync();
    using var dll = new MemoryStream();
    var emit = output.Emit(dll);
    var errors = diagnostics.Concat(analyzer).Concat(emit.Diagnostics)
        .Where(d => d.Severity is DiagnosticSeverity.Error or DiagnosticSeverity.Warning).ToList();
    bool success = expected == null ? errors.Count == 0 :
        errors.Any(d => expected.Split('|').Contains(d.Id) && d.Location.SourceTree == tree);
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
    ("Direction", "[OnlyServer, OnlyClient] Task Set();"),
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
await Check("InheritedCaller",
    "public interface IBase { void Run(Client c); } [RpcContract] public interface IGame : IBase { void Run(); }", "EMI8001");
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
        .Single(m => m.Identifier.ValueText == name).ToString();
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
Console.WriteLine($"PASS {count} compiler checks");
