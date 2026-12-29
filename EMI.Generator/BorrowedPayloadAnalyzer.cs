using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;
using System.Collections.Immutable;
using System.Linq;

namespace EMI.Generator;

/// <summary>Warn about direct escapes of pool-backed RPC inputs. C# enforces scoped views separately.</summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class BorrowedPayloadAnalyzer : DiagnosticAnalyzer
{
    private static readonly DiagnosticDescriptor Escape = new("EMI8003", "RPC data retained beyond its lifetime",
        "The RPC input '{0}' is borrowed. Copy the data or transfer an OwnedBlock before retaining it.",
        "EMI", DiagnosticSeverity.Warning, isEnabledByDefault: true);

    private static readonly DiagnosticDescriptor AsyncVoid = new("EMI8004", "Asynchronous void RPC callback",
        "Use a Task or [OneWay] Task contract for an async handler so EMI can observe its completion and exceptions",
        "EMI", DiagnosticSeverity.Error, isEnabledByDefault: true);

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics => ImmutableArray.Create(Escape, AsyncVoid);

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(start =>
        {
            var marker = start.Compilation.GetTypeByMetadataName("EMI.RpcHandlerAttribute");
            if (marker != null)
                start.RegisterOperationAction(ctx =>
                {
                    var creation = (IDelegateCreationOperation)ctx.Operation;
                    if (creation.Type is not INamedTypeSymbol { DelegateInvokeMethod.ReturnsVoid: true } type ||
                        creation.Target is not (IAnonymousFunctionOperation { Symbol.IsAsync: true } or
                            IMethodReferenceOperation { Method.IsAsync: true }) ||
                        !type.GetAttributes().Any(a => SymbolEqualityComparer.Default.Equals(a.AttributeClass, marker))) return;
                    ctx.ReportDiagnostic(Diagnostic.Create(AsyncVoid, creation.Syntax.GetLocation()));
                }, OperationKind.DelegateCreation);
            var raw = start.Compilation.GetTypeByMetadataName("EMI.NGC.RawBuffer");
            var contract = start.Compilation.GetTypeByMetadataName("EMI.RpcContractAttribute");
            if (raw == null || contract == null) return;
            start.RegisterOperationAction(ctx =>
            {
                var store = (ISimpleAssignmentOperation)ctx.Operation;
                if (store.Target is not (IFieldReferenceOperation or IPropertyReferenceOperation or IArrayElementReferenceOperation))
                    return;
                IOperation? value = store.Value;
                while (true)
                {
                    if (value is IConversionOperation conversion) value = conversion.Operand;
                    else if (value is IPropertyReferenceOperation property && property.Property.Name is "Bytes" or "Memory" or "Span")
                        value = property.Instance;
                    else if (value is IInvocationOperation { TargetMethod.Name: "Slice" } slice) value = slice.Instance;
                    else break;
                }
                if (value is not IParameterReferenceOperation reference ||
                    !SymbolEqualityComparer.Default.Equals(reference.Parameter.Type, raw) ||
                    reference.Parameter.ContainingSymbol is not IMethodSymbol handler) return;
                var type = handler.ContainingType;
                foreach (var rpc in type.AllInterfaces)
                {
                    if (!rpc.GetAttributes().Any(a => SymbolEqualityComparer.Default.Equals(a.AttributeClass, contract))) continue;
                    foreach (var source in rpc.AllInterfaces.Concat(new[] { rpc }))
                    foreach (var method in source.GetMembers().OfType<IMethodSymbol>())
                        if (SymbolEqualityComparer.Default.Equals(type.FindImplementationForInterfaceMember(method), handler))
                        {
                            ctx.ReportDiagnostic(Diagnostic.Create(Escape, store.Value.Syntax.GetLocation(), reference.Parameter.Name));
                            return;
                        }
                }
            }, OperationKind.SimpleAssignment);
        });
    }
}
