using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using SmartPackager.Schema;
using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Text;
using static SmartPackager.Schema.SchemaModel;

namespace EMI.Generator;

[Generator(LanguageNames.CSharp)]
public sealed class ContractGenerator : IIncrementalGenerator
{
    private static readonly DiagnosticDescriptor Invalid = new("EMI8001", "Invalid network contract",
        "{0}", "EMI", DiagnosticSeverity.Error, true);

    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var contracts = context.SyntaxProvider.ForAttributeWithMetadataName("EMI.RpcContractAttribute",
            static (node, _) => node is InterfaceDeclarationSyntax,
            static (syntax, _) => (INamedTypeSymbol)syntax.TargetSymbol);
        context.RegisterSourceOutput(contracts.Collect().Combine(context.CompilationProvider).Combine(context.ParseOptionsProvider),
            static (output, pair) => Generate(output, pair.Left.Right, pair.Left.Left, pair.Right.PreprocessorSymbolNames.Contains("EMI_PROFILE")));
    }

    private static void Generate(SourceProductionContext output, Compilation compilation,
        ImmutableArray<INamedTypeSymbol> contracts, bool profiling)
    {
        if (contracts.IsDefaultOrEmpty) return;
        var model = new SchemaModel(compilation, output.ReportDiagnostic, compilation.GetTypeByMetadataName("EMI.RpcBytes"));
        var modules = new List<string>();
        var seen = new HashSet<ISymbol>(SymbolEqualityComparer.Default);
        bool failed = false;
        void Error(ISymbol symbol, string message)
        {
            failed = true;
            output.ReportDiagnostic(Diagnostic.Create(Invalid, symbol.Locations.FirstOrDefault(),
                symbol.ToDisplayString() + ": " + message));
        }
        var code = new StringBuilder(Emitter.Header);
        string module = new string(compilation.AssemblyName!.Select(c => SyntaxFacts.IsIdentifierPartCharacter(c) ? c : '_').ToArray()) + "Contracts";
        if (!SyntaxFacts.IsIdentifierStartCharacter(module[0])) module = "_" + module;
        string wire = module + "Wire";
        code.AppendLine("using global::EMI; using global::System.Threading; using global::System.Threading.Tasks;");
        code.AppendLine($"using Wire = global::EMI.Generated.{wire};");
        foreach (var t in contracts.OrderBy(t => Cs(t), StringComparer.Ordinal))
        {
            output.CancellationToken.ThrowIfCancellationRequested();
            if (!seen.Add(t)) continue;
            if (t.ContainingType != null || t.Arity > 1 || t.IsFileLocal ||
                t.TypeParameters.Any(p => p.ConstraintTypes.Any(x => Cs(x) != "global::EMI.IRpcSession") ||
                    p.HasValueTypeConstraint || p.HasConstructorConstraint))
            {
                Error(t, "Use a top-level interface with at most one caller type parameter");
                continue;
            }
            string ns = t.ContainingNamespace.IsGlobalNamespace ? "" : t.ContainingNamespace.ToDisplayString();
            string qualifier = "global::" + (ns.Length == 0 ? "" : ns + ".");
            string name = (ns.Length == 0 ? "" : ns + ".") + t.Name;
            var aliases = t.GetAttributes().Where(a => a.AttributeClass?.ToDisplayString() == "EMI.RpcContractAttribute")
                .Select(a => a.ConstructorArguments[0].Value as string ?? name).ToArray();
            if (aliases.Any(string.IsNullOrWhiteSpace) || aliases.Distinct(StringComparer.Ordinal).Count() != aliases.Length)
                Error(t, "Supply unique, non-empty network names");
            var methods = new List<Operation>();
            foreach (var source in t.AllInterfaces.Concat(new[] { t }))
            foreach (var member in source.GetMembers())
            {
                if (member.IsImplicitlyDeclared) continue;
                if (!(member is IMethodSymbol m) || m.MethodKind != MethodKind.Ordinary || m.IsGenericMethod ||
                    m.IsStatic || !m.IsAbstract || m.ReturnsByRef || m.ReturnsByRefReadonly)
                {
                    Error(member, "Only abstract instance RPC methods with closed wire types are supported");
                    continue;
                }
                var op = new Operation(m, methods.Count);
                op.Analyze(model, t, Error);
                if (methods.Any(other => other.Signature == op.Signature))
                    Error(m, "Ambiguous overload after removing local context and cancellation");
                methods.Add(op);
            }
            if (methods.Count == 0) Error(t, "No RPC methods");
            if (t.Arity == 1 && !methods.Any(op => op.GenericCaller))
                Error(t, "The type parameter is only allowed as a caller parameter");
            if (model.Failed || failed) continue;
            model.Complete();
            string access = PublicInterface(t) ? "public" : "internal";
            if (ns.Length > 0) code.AppendLine($"namespace {ns} {{");
            code.AppendLine($"{access} sealed class {t.Name}Proxy {{");
            code.AppendLine($"private readonly RpcTarget _endpoint; internal {t.Name}Proxy(RpcTarget target) => _endpoint = target;");
            foreach (var op in methods)
            {
                op.ValidateLifetime(Error);
                op.EmitProxy(code, profiling);
            }
            code.AppendLine("}");
            code.AppendLine($"{access} static class {t.Name}Rpc {{");
            for (int i = 0; i < aliases.Length; ++i)
            {
                string field = "Contract" + i;
                modules.Add($"{qualifier}{t.Name}Rpc.{field}");
                code.AppendLine($"internal static readonly ContractDescriptor {field} = new({Literal(aliases[i])},");
                code.AppendLine(string.Join(",\n", methods.Select(m => m.DescribeMethod())) + ");");
            }
            code.AppendLine("public static ContractDescriptor Description(string name = null) => name switch {");
            code.AppendLine("null => Contract0,");
            for (int i = 0; i < aliases.Length; ++i) code.AppendLine($"{Literal(aliases[i])} => Contract{i},");
            code.AppendLine("_ => throw new ArgumentOutOfRangeException(nameof(name)) };");
            string generic = t.Arity == 1 ? "<" + t.TypeParameters[0].Name + ">" : "";
            string constraints = t.Arity == 1 ? Constraint(t.TypeParameters[0]) : "";
            string handlerType = Cs(t);
            var callerTypes = methods.SelectMany(m => m.CallerTypes).Distinct().ToArray();
            string invokers = string.Join(", ", methods.Select(op => op.Invoker(generic)));
            code.AppendLine($$"""
                public static {{t.Name}}Proxy Remote(Client client, RpcAddress address = default, string name = null) =>
                    new(RpcTarget.Single(client, Description(name), address));

                public static {{t.Name}}Proxy Broadcast(global::System.Collections.Generic.IEnumerable<Client> clients,
                    RpcAddress address = default, string name = null) => new(RpcTarget.Group(clients, Description(name), address));

                public static RpcBinding Bind{{generic}}(Client client, {{handlerType}} implementation,
                    long instance = 0, BindingOptions options = null, string name = null) {{constraints}} =>
                    client.Bind(Create{{generic}}(implementation, name), instance, options);

                public static IDisposable Share{{generic}}(Server server, {{handlerType}} implementation,
                    long instance = 0, BindingOptions options = null, string name = null) {{constraints}} =>
                    server.Share(Create{{generic}}(implementation, name), instance, options);

                private static RpcImplementation Create{{generic}}({{handlerType}} implementation, string name) {{constraints}} =>
                    RpcImplementation.Generated(Description(name), implementation, [{{invokers}}],
                        static client => {{(callerTypes.Length == 0 ? "true" : string.Join(" && ", callerTypes.Select(type => "client.CanSupply<" + type + ">()")))}});

                """);
            foreach (var op in methods) op.EmitReceiver(code, generic, constraints, profiling);
            code.AppendLine("}");
            if (ns.Length > 0) code.AppendLine("}");
        }
        if (model.Failed || failed) return;
        var emitter = new Emitter();
        emitter.Emit(model.Nodes);
        code.AppendLine($"namespace EMI.Generated {{ public static class {module} {{");
        code.AppendLine($"public static IContractModule Instance {{ get; }} = new ContractModule({string.Join(", ", modules)}); }}");
        code.AppendLine($"internal static class {wire} {{").Append(emitter).AppendLine("} }");
        output.AddSource("EMI.Contracts.g.cs", code.ToString());
    }

    private static bool PublicInterface(INamedTypeSymbol t) => t.DeclaredAccessibility == Accessibility.Public;

    private static string Constraint(ITypeParameterSymbol parameter)
    {
        var parts = new List<string>();
        if (parameter.HasReferenceTypeConstraint) parts.Add("class");
        parts.AddRange(parameter.ConstraintTypes.Select(Cs));
        return parts.Count == 0 ? "" : $"where {parameter.Name} : {string.Join(", ", parts)}";
    }
}
