using EMI;
using EMI.Generated;
using EMI.Network;
using EMI.NetTCP;
using EMI.NetUDP;

internal static class ProbeOptions
{
    public static INetworkService Transport(string mode) =>
        mode == "udp" ? NetUDPService.Service : NetTCPService.Service;

    public static void LogContractMismatch(EMI.DebugLog.Logger logger)
    {
        logger.OnMessage += (_, _, _, text) =>
        {
            if (text.Contains("code=ContractMismatch", StringComparison.Ordinal)) Console.WriteLine(text);
        };
    }

    public static NetworkConfiguration Build()
    {
        var builder = new NetworkConfigurationBuilder().AddModule(Probe_ContractsContracts.Instance);
#if LOBBY
        builder.AddModule(Probe_LobbyContracts.Instance);
#endif
        return builder.Build();
    }
}
