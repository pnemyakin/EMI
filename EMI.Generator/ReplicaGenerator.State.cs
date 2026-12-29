using Microsoft.CodeAnalysis;
using SmartPackager.Schema;
using System;
using System.Globalization;
using System.Linq;
using System.Text;
using static SmartPackager.Schema.SchemaModel;

namespace EMI.Generator
{
    public sealed partial class ReplicaGenerator
    {
        private static ITypeSymbol MemberType(ISymbol member) =>
            member is IFieldSymbol field ? field.Type : ((IPropertySymbol)member).Type;

        private static string NullableType(ISymbol member) =>
            MemberType(member).ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat
                .WithMiscellaneousOptions(SymbolDisplayFormat.FullyQualifiedFormat.MiscellaneousOptions |
                    SymbolDisplayMiscellaneousOptions.IncludeNullableReferenceTypeModifier));

        private static bool Project(INamedTypeSymbol t, string ns, ISymbol[] members, bool automatic, SchemaModel model,
            StringBuilder owner, StringBuilder wire, Action<ISymbol, string> error)
        {
            if (members.Length is < 1 or > 64)
            {
                error(t, "ReplicaState requires 1 to 64 Replicated members");
                return false;
            }
            foreach (var name in new[] { "Fields", "NetworkState", "CaptureState", "FieldsChanged", "CreateSchema", "ReplicaChanged" })
            {
                if (t.Name != name && t.GetMembers(name).IsEmpty) continue;
                error(t, $"ReplicaState reserves '{name}' for the generated API");
                return false;
            }
            var nodes = new Node[members.Length];
            for (int i = 0; i < members.Length; ++i)
            {
                var member = members[i];
                var type = MemberType(member);
                if (type.IsRefLikeType || type.TypeKind is TypeKind.Pointer or TypeKind.FunctionPointer ||
                    member.Name is "Codec" or "__FieldCodec" or "ToString" or "Equals" or "GetHashCode" or "Deconstruct")
                {
                    error(member, "Select a storable member with a name available on the generated snapshot");
                    return false;
                }
                nodes[i] = model.ReplicaField(member, type);
            }
            model.Complete();
            if (model.Failed) return false;
            long minimum = nodes.Sum(n => (long)n.MinimumSize);
            if (minimum > int.MaxValue)
            {
                error(t, "Replica state exceeds the maximum message size");
                return false;
            }
            ulong graph = 0;
            var schema = new StringBuilder("replica-fields/1");
            for (int i = 0; i < members.Length; ++i)
            {
                var n = nodes[i];
                if (n.Lifetime != Lifetime.Independent)
                {
                    error(members[i], "Replicated values require independent lifetime");
                    return false;
                }
                if (n.NeedsIdentity) graph |= 1UL << i;
                n.RequireOperations(false);
                string descriptor = Describe(n);
                schema.Append(FormattableString.Invariant($"\n{members[i].Name}:{descriptor.Length}:{descriptor}"));
            }
            schema.Append(FormattableString.Invariant($"\ngraph:{graph}"));
            if (ns.Length != 0)
            {
                owner.AppendLine($"namespace {ns} {{");
                wire.AppendLine($"namespace {ns} {{");
            }
            string values = string.Join(", ", members.Select(p => "this.@" + p.Name));
            string parameters = string.Join(", ", members.Select(p => $"{NullableType(p)} @{p.Name}"));
            string source = automatic ? "IReplicaFieldChanges" : "IReplicaModel";
            string changeEvent = automatic ? "public event global::System.Action<ulong>? FieldsChanged;" : "";
            owner.AppendLine($$"""
                partial class @{{t.Name}} : global::EMI.Replication.{{source}}<{{Cs(t)}}.NetworkState>
                {
                    {{changeEvent}}
                    public NetworkState CaptureState() => new({{values}});
                    public static global::EMI.Replication.ReplicaSchema<TCreation, NetworkState> CreateSchema<TCreation>(
                        string name, global::SmartPackager.WireCodec<TCreation> creation) => new(name, creation, NetworkState.Codec);
                    public static class Fields {
                """);
            for (int i = 0; i < members.Length; ++i)
                owner.AppendLine($"public const ulong @{members[i].Name} = 1UL << {i.ToString(CultureInfo.InvariantCulture)};");
            owner.AppendLine("}");
            owner.AppendLine($"public readonly partial record struct NetworkState({parameters});");
            owner.AppendLine("}");

            const string prefix = "global::EMI.Generated.ReplicaStateWire.";
            string fixedSize = nodes.All(n => n.Size >= 0) ? minimum.ToString(CultureInfo.InvariantCulture) : "-1";
            wire.AppendLine($$"""
                partial class @{{t.Name}}
                {
                    public readonly partial record struct NetworkState
                    {
                        public static global::EMI.Replication.ReplicaFieldCodec<NetworkState> Codec { get; } = new __FieldCodec();
                        private sealed class __FieldCodec : global::EMI.Replication.ReplicaFieldCodec<NetworkState>
                        {
                            internal __FieldCodec() : base({{members.Length}}, {{graph.ToString(CultureInfo.InvariantCulture)}}UL) { }
                            public override string Schema => {{Literal(schema.ToString())}};
                            public override int FixedSize => {{fixedSize}};
                            public override int MinimumSize => {{minimum.ToString(CultureInfo.InvariantCulture)}};
                            protected override int MeasureFields(ref MeasureContext c, NetworkState v, ulong mask) {
                                int size = 0;
                                checked {
                """);
            for (int i = 0; i < members.Length; ++i)
            {
                string field = "@" + members[i].Name;
                wire.AppendLine($"if ((mask & Fields.{field}) != 0) size += {nodes[i].Measure("v." + field, false, prefix)};");
            }
            wire.AppendLine("} return size; }");
            wire.AppendLine("protected override void WriteFields(ref WireWriter w, NetworkState v, ulong mask) {");
            for (int i = 0; i < members.Length; ++i)
            {
                string field = "@" + members[i].Name;
                wire.AppendLine($"if ((mask & Fields.{field}) != 0) {{ {nodes[i].Write("v." + field, false, prefix)} }}");
            }
            wire.AppendLine("}");
            wire.AppendLine("protected override NetworkState ReadFields(scoped ref WireReader r, ulong mask) => new(");
            wire.AppendLine(string.Join(",\n", members.Select((p, i) =>
                $"(mask & Fields.@{p.Name}) != 0 ? {nodes[i].Read(false, prefix)} : default")) + ");");
            wire.AppendLine("protected override NetworkState Merge(NetworkState previous, NetworkState changes, ulong mask) => new(");
            wire.AppendLine(string.Join(",\n", members.Select(p =>
                $"(mask & Fields.@{p.Name}) != 0 ? changes.@{p.Name} : previous.@{p.Name}")) + ");");
            wire.AppendLine("} } }");
            if (ns.Length != 0)
            {
                owner.AppendLine("}");
                wire.AppendLine("}");
            }
            return true;
        }
    }
}

namespace SmartPackager.Schema
{
    // EMI links the same Roslyn schema sources as SmartPackager. Use its member
    // formats, including PackRange and PackVarInt, without another runtime registry.
    internal sealed partial class SchemaModel
    {
        internal Node ReplicaField(ISymbol member, ITypeSymbol type)
        {
            string path = member.ToDisplayString();
            var location = member.Locations.FirstOrDefault();
            return MemberFormat(member, Add(type, location, path), location, path);
        }
    }
}
