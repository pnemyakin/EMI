using Microsoft.CodeAnalysis;
using SmartPackager.Schema;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using static SmartPackager.Schema.SchemaModel;

namespace EMI.Generator;

internal sealed partial class Operation(IMethodSymbol method, int index)
{
    private const string Raw = "global::EMI.NGC.RawBuffer";
    private const string Block = "global::EMI.OwnedBlock";
    private const string Token = "global::System.Threading.CancellationToken";
    private readonly List<(IParameterSymbol Parameter, Node? Wire)> args = new();
    private readonly List<string> call = new();
    private string? result;
    private Node? response;
    private string completion = "";
    private string roleSchema = "";
    private bool fast, urgent;
    private bool treeArgs, treeReply;
    private string argumentsType = "Arguments" + index;
    private string direction = "Both";
    private int ordered = -1, latest = -1;

    internal int Id => index;
    internal bool GenericCaller { get; private set; }
    internal List<string> CallerTypes { get; } = new();
    internal string Signature => method.Name + "(" + string.Join(",", args.Select(a => Cs(a.Parameter.Type))) + ")";
    private AttributeData? Attr(string name) => method.GetAttributes()
        .FirstOrDefault(a => a.AttributeClass?.ToDisplayString() == "EMI." + name + "Attribute");
    private bool Has(string name) => Attr(name) != null;

    internal void Analyze(SchemaModel model, INamedTypeSymbol contract, Action<ISymbol, string> error)
    {
        // A contract may itself contain a method called Arguments0.
        if (method.ReturnsVoid)
            while (contract.GetMembers(argumentsType).Length != 0 ||
                contract.AllInterfaces.Any(t => t.GetMembers(argumentsType).Length != 0)) argumentsType += "_";
        var returnType = method.ReturnType as INamedTypeSymbol;
        completion = method.ReturnsVoid ? "Notification" : Has("OneWay") ? "Send" : "Acknowledged";
        if (returnType?.OriginalDefinition.ToDisplayString() == "System.Threading.Tasks.Task<TResult>")
        {
            completion = "Result";
            var type = returnType.TypeArguments[0];
            result = Cs(type);
            if (result != Raw) response = model.Add(type, method.Locations.FirstOrDefault(), method.Name + ".return");
        }
        else if (!method.ReturnsVoid && Cs(method.ReturnType) != "global::System.Threading.Tasks.Task")
            error(method, "Return void, Task or Task<T> instead of a synchronous result");
        fast = Has("Fast");
        urgent = Has("Urgent");
        if (Has("Ordered")) ordered = Convert.ToInt32(Attr("Ordered")!.ConstructorArguments[0].Value);
        if (Has("Latest")) latest = Convert.ToInt32(Attr("Latest")!.ConstructorArguments[0].Value);
        bool toServer = Has("ToServer") || Has("OnlyServer");
        bool toClient = Has("ToClient") || Has("OnlyClient");
        if (toServer) direction = "ToServer";
        if (toClient) direction = "ToClient";
        if (toServer && toClient || Has("OneWay") && completion != "Send" ||
            ordered >= 0 && (fast || latest >= 0) || (fast || latest >= 0) && completion is "Result" or "Acknowledged")
            error(method, "Invalid direction or delivery. Ordered requires Guaranteed. Replies cannot use Fast, Latest or OneWay");

        int forwarded = 0;
        foreach (var p in method.Parameters)
        {
            if (p.RefKind != RefKind.None) error(p, "ref, in and out parameters cannot cross a network boundary");
            string type = Cs(p.Type);
            if (type == Token)
            {
                if (p.Ordinal != method.Parameters.Length - 1) error(p, "CancellationToken must be last");
                call.Add("invocation.Cancellation");
            }
            else if (type == "global::EMI.ForwardingContext")
            {
                if (++forwarded > 1) error(p, "Ambiguous forwarding context");
                call.Add("invocation.Forwarding");
            }
            else if (type == "global::EMI.Client" || type == "global::EMI.IRpcSession" ||
                p.Type.AllInterfaces.Any(t => Cs(t) == "global::EMI.IRpcSession") ||
                contract.TypeParameters.Any(t => SymbolEqualityComparer.Default.Equals(t, p.Type)))
            {
                if (p.Type.TypeKind == TypeKind.TypeParameter) GenericCaller = true;
                if (CallerTypes.Count > 0) error(p, "Ambiguous caller");
                CallerTypes.Add(type);
                call.Add("invocation.Client.Caller<" + type + ">()");
            }
            else
            {
                call.Add("a" + args.Count);
                args.Add((p, type is Raw or Block ? null :
                    model.Add(p.Type, p.Locations.FirstOrDefault(), method.Name + "." + p.Name)));
            }
        }
        var roles = new List<string>();
        var seenRoles = new HashSet<(string, string)>();
        for (int i = 0; i < args.Count; ++i)
        {
            var parameter = args[i].Parameter;
            var attr = parameter.GetAttributes().FirstOrDefault(a => a.AttributeClass?.ToDisplayString() == "EMI.RpcArgumentAttribute");
            string type = Cs(parameter.Type);
            if (attr == null && args.Count(a => Cs(a.Parameter.Type) == type) == 1) continue;
            string? role = attr == null ? parameter.Name : attr.ConstructorArguments.FirstOrDefault().Value as string;
            if (string.IsNullOrEmpty(role) || !Microsoft.CodeAnalysis.CSharp.SyntaxFacts.IsValidIdentifier(role!) ||
                !seenRoles.Add((type, role!)))
                error(parameter, "Use distinct stable RPC argument identifiers for parameters of the same type");
            else roles.Add(i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "=" + role);
        }
        if (roles.Count != 0) roleSchema = "\n@roles:" + string.Join("|", roles);
        if (args.Sum(a => (long)System.Math.Max(0, a.Wire?.Size ?? 0)) > int.MaxValue - 64)
            error(method, "Fixed RPC payload and header exceed the maximum message size");
        if (args.Any(a => Cs(a.Parameter.Type) == Block) && args.Count != 1)
            error(method, "OwnedBlock transfers the complete payload and must be the only wire argument");
        if (!model.Failed)
        {
            treeArgs = model.PlanTree(args.Where(a => a.Wire != null).Select(a => a.Wire!));
            treeReply = response != null && model.PlanTree(new[] { response });
        }
    }

    internal void ValidateLifetime(Action<ISymbol, string> error)
    {
        foreach (var a in args)
        {
            if ((a.Wire?.Lifetime == Lifetime.Borrowed || a.Parameter.Type.IsRefLikeType) &&
                (!method.ReturnsVoid || !a.Parameter.Type.IsRefLikeType || a.Parameter.ScopedKind == ScopedKind.None))
                error(a.Parameter, "Borrowed payloads require a scoped ref struct argument on a synchronous void method");
        }
        if (response?.Lifetime == Lifetime.Borrowed) error(method, "Cannot return a borrowed payload");
    }

    private int Fixed => args.All(a => a.Wire?.Size >= 0) ? args.Sum(a => a.Wire!.Size) : -1;
    internal void Manifest(SchemaManifest manifest, string alias)
    {
        string path = "rpc/" + Literal(alias) + "/" + Signature;
        manifest.Add(path, FormattableString.Invariant(
            $"{completion} {direction} fast={fast} ordered={ordered} latest={latest} urgent={urgent} size={Fixed} result={result}{roleSchema}"));
        for (int i = 0; i < args.Count; ++i)
        {
            var (parameter, wire) = args[i];
            string key = path + "/arg" + i;
            if (wire == null) manifest.Add(key, Cs(parameter.Type) + ":v1");
            else manifest.Root(key, wire);
        }
        if (response != null) manifest.Root(path + "/result", response);
    }

    internal string DescribeMethod()
    {
        var schemas = string.Join(";", args.Select(a => a.Wire == null ? Cs(a.Parameter.Type) + ":v1" : Describe(a.Wire)));
        schemas += roleSchema;
        string reply = result == null ? "null" : Literal(response == null ? "raw:v1" : Describe(response));
        return $"new MethodDescriptor({Literal(Signature)}, {Literal(schemas)}, {reply}, RpcCompletion.{completion}, " +
               $"RpcDirection.{direction}, {Flag(fast)}, {ordered}, {latest}, {Flag(urgent)}, {Fixed})";
    }

    private static string Flag(bool b) => b ? "true" : "false";
    private static string Size(Node n, string v, bool tree) => n.Measure(v, tree, "Wire.");
    private static string Write(Node? n, string v, bool tree) => n == null ? $"w.Bytes({v}.Span);" : n.Write(v, tree, "Wire.");

    internal void EmitProxy(StringBuilder code, bool profiling)
    {
        string type = Cs(method.ReturnType);
        if (method.ReturnsVoid)
        {
            code.AppendLine($"public void @{method.Name}({Parameters()}) {{");
            code.AppendLine($"this._endpoint.Notify({Id}, new {argumentsType}({Arguments()}));");
            code.AppendLine("}");
            EmitNotificationBody(code);
            return;
        }

        // params must remain last. Offer an additional array + token overload.
        if (Variadic)
            code.AppendLine($"public {type} @{method.Name}({Parameters(false)}) => this.@{method.Name}({Arguments("default(global::System.Threading.CancellationToken)")});");
        code.AppendLine($"public {type} @{method.Name}({Parameters(optional: !Variadic)}) {{");
        string token = "@" + TokenName;
        var names = new Dictionary<IParameterSymbol, string>(SymbolEqualityComparer.Default);
        var locals = new HashSet<string>(StringComparer.Ordinal)
        {
            "body", "block", "w", "c", "_endpoint", "recipients", "Wire", "packStarted", "ReadReply" + Id
        };
        // Preserve user-visible names even if they happen to shadow generated locals.
        if (locals.Contains(TokenName) || args.Any(a => locals.Contains(a.Parameter.Name)))
        {
            string core = "__Send" + Id;
            while (method.ContainingType.GetMembers(core).Length != 0) core += "_";
            code.AppendLine($"return this.{core}({Arguments(token)}); }}");
            var parameters = new List<string>();
            foreach (var a in args)
            {
                string key = "arg" + names.Count;
                names.Add(a.Parameter, key);
                parameters.Add(Parameter(a.Parameter, false, key));
            }
            token = "cancellationToken";
            parameters.Add(Token + " " + token);
            code.AppendLine($"private {type} {core}({string.Join(", ", parameters)}) {{");
        }
        else foreach (var a in args) names.Add(a.Parameter, a.Parameter.Name);
        code.AppendLine($"{token}.ThrowIfCancellationRequested();");
        bool selection = completion == "Send";
        string destination = selection ? "recipients" : "_endpoint";
        if (selection)
        {
            code.AppendLine($"var recipients = _endpoint.SelectRecipients({Id});");
            code.AppendLine($"if (recipients == null) return _endpoint.RejectedSend({Id});");
        }
        else code.AppendLine($"_endpoint.CheckSend({Id});");
        if (profiling) code.AppendLine("long packStarted = global::EMI.NetworkProfiler.Timestamp();");
        string size = MeasureArguments(code, names);
        code.AppendLine($"using var body = {destination}.Rent({Id}, checked({size}));");
        EmitArguments(code, names);
        if (profiling) code.AppendLine($"_endpoint.ProfilePacked({Id}, packStarted, body.Length);");
        code.AppendLine(completion switch
        {
            "Send" => $"return recipients.SendAsync({Id}, body, {token});",
            "Acknowledged" => $"return _endpoint.RequestAsync({Id}, body, {token});",
            _ => $"return _endpoint.RequestAsync<{result}>({Id}, body, ReadReply{Id}, {token});"
        });
        code.AppendLine("}");
        if (result == null) return;
        string read = response == null ? "RpcInvocation.ReadRawResult(connection, ref r)" :
            response.IsBlock ? Emitter.ReadBlock(response, $"r.Take({response.Size})", "Wire.") :
            response.Read(treeReply, "Wire.");
        code.AppendLine($"private static {result} ReadReply{Id}(Client connection, scoped ref WireReader r) => {read};");
    }

    private string MeasureArguments(StringBuilder code, Dictionary<IParameterSymbol, string> names)
    {
        bool context = args.Any(a => a.Wire?.NeedsMeasureContext == true);
        if (context) code.AppendLine("MeasureContext c = default;");
        int fixedPart = args.Where(a => a.Wire?.Size >= 0).Sum(a => a.Wire!.Size);
        return string.Join(" + ", new[] { fixedPart.ToString(System.Globalization.CultureInfo.InvariantCulture) }
            .Concat(args.Where(a => a.Wire == null || a.Wire.Size < 0).Select(a => a.Wire == null
                ? $"4 + @{names[a.Parameter]}.Length" : Size(a.Wire, "@" + names[a.Parameter], treeArgs))));
    }

    // A constrained call avoids delegates, captures and boxing. Borrowed arguments
    // cannot outlive this call. No user serializer runs under the outbound lock.
    private void EmitNotificationBody(StringBuilder code)
    {
        var names = new Dictionary<IParameterSymbol, string>(SymbolEqualityComparer.Default);
        var parameters = new List<string>();
        code.AppendLine($"private readonly ref struct {argumentsType} : global::EMI.IRpcBody {{");
        foreach (var a in args)
        {
            string key = "arg" + names.Count;
            names.Add(a.Parameter, key);
            parameters.Add(Cs(a.Parameter.Type) + " " + key);
            code.AppendLine($"private readonly {Cs(a.Parameter.Type)} {key};");
        }
        if (args.Count != 0)
        {
            code.AppendLine($"internal {argumentsType}({string.Join(", ", parameters)}) {{");
            foreach (var a in args) code.AppendLine($"this.{names[a.Parameter]} = {names[a.Parameter]};");
            code.AppendLine("}");
        }
        code.AppendLine("public int Measure() {");
        string size = MeasureArguments(code, names);
        code.AppendLine($"return checked({size});");
        code.AppendLine("}");
        // Once Measure() has folded to a constant, an inline writer can
        // use the checked span length for the entire fixed block.
        // Both paths call Write. Keep the variable-size serializer out of
        // line to avoid expanding it twice in each native specialization.
        if (Fixed >= 0 && args.All(a => a.Wire?.IsBlock == true))
            code.AppendLine("[MethodImpl(MethodImplOptions.AggressiveInlining)]");
        else
            code.AppendLine("[MethodImpl(MethodImplOptions.NoInlining)]");
        code.AppendLine("public void Write(scoped Span<byte> payload) {");
        EmitArguments(code, names);
        code.AppendLine("} }");
    }

    // Each run of fixed scalar fields and structs needs one validated span.
    // Custom representations and variable arguments still share the message context.
    private void EmitArguments(StringBuilder code, Dictionary<IParameterSymbol, string>? names)
    {
        bool read = names == null;
        string payload = method.ReturnsVoid ? "payload" : "body.Span";
        bool fixedBlock = args.All(a => a.Wire?.IsBlock == true);
        if (fixedBlock)
        {
            if (read)
            {
                code.AppendLine("var block = invocation.Body;");
                code.AppendLine($"if (block.Length != {Fixed}) throw new InvalidDataException(\"RPC payload size mismatch.\");");
            }
            else if (args.Count > 0) code.AppendLine($"var block = {payload};");
            if (args.Count == 0) return;
        }
        else
        {
            code.AppendLine(read ? "var r = new WireReader(invocation.Body, invocation.Client.MaxCollectionBytes);"
                : $"var w = new WireWriter({payload});");
            if (args.Any(a => a.Wire?.IsBlock == true))
                code.AppendLine(read ? "scoped ReadOnlySpan<byte> block;" : "scoped Span<byte> block;");
        }
        for (int i = 0; i < args.Count;)
        {
            var a = args[i];
            if (a.Wire?.IsBlock != true)
            {
                if (read)
                {
                    string expression = a.Wire != null ? a.Wire.Read(treeArgs, "Wire.") :
                        Cs(a.Parameter.Type) == Raw ? "invocation.ReadRaw(ref r)" : "invocation.TakeBlock(ref r)";
                    code.AppendLine($"var a{i} = {expression};");
                }
                else code.AppendLine(Write(a.Wire, "@" + names![a.Parameter], treeArgs));
                ++i;
                continue;
            }

            int end = i, size = 0;
            while (end < args.Count && args[end].Wire?.IsBlock == true)
                size += args[end++].Wire!.Size;
            if (!fixedBlock) code.AppendLine($"block = {(read ? "r" : "w")}.Take({size});");
            for (int offset = 0; i < end; ++i)
            {
                var node = args[i].Wire!;
                string span = offset == 0 ? "block" : $"block.Slice({offset})";
                code.AppendLine(read ? $"var a{i} = {Emitter.ReadBlock(node, span, "Wire.")};"
                    : Emitter.WriteBlock(node, "@" + names![args[i].Parameter], span, "Wire."));
                offset += node.Size;
            }
        }
        if (!fixedBlock) code.AppendLine(read ? "r.Finish();" : method.ReturnsVoid ? "w.AssertSize(payload.Length);" : "w.AssertSize(body.Length);");
    }

    private bool ScopedNotification => method.ReturnsVoid && ordered < 0 && latest < 0;
    internal string Invoker(string generic) =>
        (ScopedNotification ? "(global::EMI.RpcNotificationInvoker)" : "(global::EMI.RpcInvoker)") + "Invoke" + Id + generic;

    internal void EmitReceiver(StringBuilder code, string generic, string constraints, bool profiling)
    {
        if (ScopedNotification)
            code.AppendLine($"private static void Invoke{Id}{generic}(scoped global::EMI.RpcNotification invocation) {constraints} {{");
        else code.AppendLine($"private static ValueTask Invoke{Id}{generic}(RpcInvocation invocation) {constraints} {{");
        EmitArguments(code, null);
        // Ownership is transferred by Decoded. A superseded call must release its own block.
        if (latest >= 0) code.AppendLine("if (!invocation.IsCurrent) return default;");
        code.AppendLine($"invocation.Decoded({Flag(args.All(a => a.Wire == null || a.Wire.Lifetime == Lifetime.Independent))});");
        string invoke = $"(({Cs(method.ContainingType)})invocation.Handler).@{method.Name}({string.Join(", ", call)})";
        if (ScopedNotification) code.AppendLine($"{invoke};");
        else if (method.ReturnsVoid) code.AppendLine($"{invoke}; return default;");
        else if (result == null) code.AppendLine($"return new ValueTask({invoke});");
        else code.AppendLine($"return Finish{Id}(invocation, {invoke});");
        code.AppendLine("}");
        if (result == null) return;
        code.AppendLine($"private static async ValueTask Finish{Id}(RpcInvocation invocation, Task<{result}> pending) {{");
        code.AppendLine((response == null ? "using " : "") + "var result = await pending.ConfigureAwait(false);");
        if (profiling) code.AppendLine("long packStarted = global::EMI.NetworkProfiler.Timestamp();");
        if (response?.NeedsMeasureContext == true) code.AppendLine("MeasureContext c = default;");
        code.AppendLine("int size = checked(" + (response == null ? "4 + result.Length" : Size(response, "result", treeReply)) + ");");
        if (response?.IsBlock == true)
            code.AppendLine(Emitter.WriteBlock(response, "result", "invocation.Reply(size)", "Wire."));
        else
        {
            code.AppendLine("var w = new WireWriter(invocation.Reply(size));");
            code.AppendLine(Write(response, "result", treeReply));
            code.AppendLine("w.AssertSize(size);");
        }
        if (profiling) code.AppendLine("invocation.ProfilePacked(packStarted, size);");
        code.AppendLine("}");
    }
}
