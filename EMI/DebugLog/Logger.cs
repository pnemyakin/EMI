#nullable enable
namespace EMI.DebugLog;

/// <summary>Local diagnostics. Exception details never go on the wire.</summary>
public sealed class Logger
{
    public delegate void Message(Client? client, LogType type, DateTime time, string message);
    public event Message? OnMessage;
    internal Logger() { }

    private static string SingleLine(string? value) => (value ?? "").Replace('\r', ' ').Replace('\n', ' ');

    internal void Closed(Client peer, DisconnectInfo reason, string stage, Exception? error)
    {
        if (OnMessage == null) return;
        var level = reason.Code switch
        {
            DisconnectCode.Normal or DisconnectCode.ServerStopped or DisconnectCode.HostTransfer => LogType.Message,
            DisconnectCode.ProtocolViolation or DisconnectCode.InternalError or DisconnectCode.GuaranteeLost => LogType.CriticalError,
            _ => LogType.Warning
        };
        string text = $"connection={peer.Id} transport={SingleLine(peer.Peer.Transport)} " +
            $"version={SingleLine(peer.Settings?.RemoteVersion)} stage={SingleLine(stage)} " +
            $"code={reason.Code} source={reason.Source} detail={SingleLine(reason.Explanation)}";
        if (error != null) text += Environment.NewLine + error;
        OnMessage?.Invoke(peer, level, DateTime.Now, text);
    }

    internal void ContractMismatch(Client peer)
    {
        var log = OnMessage;
        if (log == null) return;
        var config = peer.Configuration;
        string header = $"connection={peer.Id} transport={SingleLine(peer.Peer.Transport)} " +
            $"stage=handshake code=ContractMismatch localHash={config.Hash} contracts={config.ContractHashes.Count}";
        string list = config.FormatContracts();
        log(peer, LogType.Warning, DateTime.Now, list.Length == 0 ? header : header + "\n" + list);
    }

    internal void Refused(Client peer, RpcWarning warning)
    {
        if (OnMessage == null) return;
        OnMessage?.Invoke(peer, LogType.Warning, DateTime.Now, warning.ToString());
    }

    public void LogWarning(string message) => OnMessage?.Invoke(null, LogType.Warning, DateTime.Now, message);
}
