using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using SmartPackager.Schema;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using static SmartPackager.Schema.SchemaModel;

namespace EMI.Generator;

internal sealed partial class Operation
{
    internal bool CanBroadcast => completion is "Notification" or "Send";
    private IParameterSymbol? Cancellation => method.Parameters.LastOrDefault() is { } p && Cs(p.Type) == Token ? p : null;
    private bool Variadic => args.Count != 0 && args[args.Count - 1].Parameter.IsParams;
    internal bool MatchesContract => method.Parameters.Length == args.Count + (!method.ReturnsVoid && Cancellation != null ? 1 : 0);

    // Spell constants by value. A default may refer to a private const, an alias
    // or a using directive that is unavailable in the generated file.
    private static string Constant(IParameterSymbol p)
    {
        var value = p.ExplicitDefaultValue;
        if (value == null) return "default";
        string text = value switch
        {
            float v when float.IsNaN(v) => "float.NaN",
            float v when float.IsPositiveInfinity(v) => "float.PositiveInfinity",
            float v when float.IsNegativeInfinity(v) => "float.NegativeInfinity",
            double v when double.IsNaN(v) => "double.NaN",
            double v when double.IsPositiveInfinity(v) => "double.PositiveInfinity",
            double v when double.IsNegativeInfinity(v) => "double.NegativeInfinity",
            float v => v.ToString("R", CultureInfo.InvariantCulture) + "F",
            double v => v.ToString("R", CultureInfo.InvariantCulture) + "D",
            decimal v => v.ToString(CultureInfo.InvariantCulture) + "M",
            ulong v => v.ToString(CultureInfo.InvariantCulture) + "UL",
            _ => SymbolDisplay.FormatPrimitive(value, quoteStrings: true, useHexadecimalNumbers: false)
        };
        var type = p.Type is INamedTypeSymbol n && n.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T
            ? n.TypeArguments[0] : p.Type;
        return type.TypeKind == TypeKind.Enum ? $"({Cs(type)})({text})" : text;
    }

    private static string Parameter(IParameterSymbol p, bool optional, string? name = null)
    {
        string prefix = optional && p.IsParams ? "params " : p.ScopedKind == ScopedKind.ScopedValue ? "scoped " : "";
        string suffix = optional && p.HasExplicitDefaultValue ? " = " + Constant(p) : "";
        return prefix + Cs(p.Type) + " @" + (name ?? p.Name) + suffix;
    }

    private string TokenName
    {
        get
        {
            if (Cancellation is { } declared) return declared.Name;
            string name = "cancellationToken";
            while (args.Any(a => a.Parameter.Name == name)) name += "_";
            return name;
        }
    }

    private string Parameters(bool withToken = true, bool optional = true)
    {
        var values = args.Select(a => Parameter(a.Parameter, optional)).ToList();
        if (!method.ReturnsVoid && withToken)
            values.Add(Token + " @" + TokenName + (optional ? " = default" : ""));
        return string.Join(", ", values);
    }

    private string Arguments(string? last = null) =>
        string.Join(", ", args.Select(a => "@" + a.Parameter.Name).Concat(last == null ? Array.Empty<string>() : new[] { last }));

    internal void EmitBroadcastMember(StringBuilder code)
    {
        if (Variadic && !method.ReturnsVoid)
            code.AppendLine($"{Cs(method.ReturnType)} @{method.Name}({Parameters(false)});");
        code.AppendLine($"{Cs(method.ReturnType)} @{method.Name}({Parameters(optional: !Variadic || method.ReturnsVoid)});");
    }

    internal void EmitInterfaceBridge(StringBuilder code)
    {
        // The extra optional cancellation parameter is convenient for concrete
        // callers, but does not implement a tokenless Task member in the CLR.
        if (method.ReturnsVoid || Cancellation != null || Variadic) return;
        code.AppendLine($"{Cs(method.ReturnType)} {Cs(method.ContainingType)}.@{method.Name}({Parameters(false, false)}) => " +
            $"this.@{method.Name}({Arguments("default(global::System.Threading.CancellationToken)")});");
    }

    // Only the adapter has a delegate invocation. Normal interface bindings keep
    // the same direct dispatch and the same descriptor, serializer and lifetime.
    internal void EmitHandler(StringBuilder code, string contract)
    {
        if (args.Any(a => a.Wire == null || a.Wire.Lifetime != Lifetime.Independent || a.Parameter.Type.IsRefLikeType) ||
            result == Raw) return;
        string type = Cs(method.ReturnType);
        string parameters = string.Join(", ", method.Parameters.Select(p => Parameter(p, false)));
        string values = string.Join(", ", method.Parameters.Select(p => "@" + p.Name));
        code.AppendLine($$"""
            [global::EMI.RpcHandler]
            public delegate {{type}} Handler({{parameters}});
            private sealed class Adapter : {{contract}}
            {
                private readonly Handler _handler;
                internal Adapter(Handler handler) => _handler = handler ?? throw new ArgumentNullException(nameof(handler));
                {{type}} {{Cs(method.ContainingType)}}.@{{method.Name}}({{parameters}}) => this._handler({{values}});
            }
            public static RpcBinding Bind(Client client, Handler handler,
                long instance = 0, BindingOptions options = null, string name = null) =>
                Bind(client, new Adapter(handler), instance, options, name);
            public static void Replace(RpcBinding binding, Handler handler) =>
                Replace(binding, new Adapter(handler));
            public static IDisposable Share(Server server, Handler handler,
                long instance = 0, BindingOptions options = null, string name = null) =>
                Share(server, new Adapter(handler), instance, options, name);
            """);
    }
}
