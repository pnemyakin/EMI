using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using EMI;
using EMI.NetStream;
using EMI.NetTCP;
using EMI.NetUDP;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Test.SyncInterface;

[TestClass]
public sealed class BuildTests
{
    [TestMethod]
    public void InstrumentationIsCompiledOnlyWhenSelected()
    {
        foreach (var type in new[] { typeof(Client), typeof(NetUDPService), typeof(NetTCPService),
                                     typeof(StreamContracts), typeof(IMovementRpc) })
        {
            using var file = File.OpenRead(type.Assembly.Location);
            using var pe = new PEReader(file);
            var metadata = pe.GetMetadataReader();
            var names = metadata.TypeDefinitions.Select(t => metadata.GetTypeDefinition(t).Name)
                .Concat(metadata.TypeReferences.Select(t => metadata.GetTypeReference(t).Name))
                .Concat(metadata.MethodDefinitions.Select(m => metadata.GetMethodDefinition(m).Name))
                .Concat(metadata.FieldDefinitions.Select(f => metadata.GetFieldDefinition(f).Name))
                .Concat(metadata.MemberReferences.Select(m => metadata.GetMemberReference(m).Name))
                .Select(s => metadata.GetString(s)).ToHashSet(StringComparer.Ordinal);
            var binary = type.Assembly.GetName().Name;
            Assert.IsFalse(names.Contains("DynamicMethod") || names.Contains("ILGenerator") ||
                names.Contains("DispatchProxy"), binary);
#if EMI_PROFILE
            Assert.IsTrue(names.Contains("NetworkProfiler"), binary);
            if (type == typeof(Client) || type == typeof(StreamContracts) || type == typeof(IMovementRpc))
                Assert.IsTrue(names.Contains("ProfilePacked"), binary);
#else
            foreach (string marker in new[] { "NetworkProfiler", "IProfiledTransport", "ProfilePacked", "ProfileMethod",
                "ProfileSkip", "get_ProfileTransport", "ConnectionProfile", "_wirePackets", "_timerRetries",
                "_lastAckDelay", "_ticket", "<Ticket>k__BackingField", "<BatchCount>k__BackingField" })
                Assert.IsFalse(names.Contains(marker), $"{binary} contains diagnostic symbol {marker}");
#endif
        }
    }
}
