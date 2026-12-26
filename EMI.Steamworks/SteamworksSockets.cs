using System.Buffers;
using System.Collections.Concurrent;
using System.Runtime.InteropServices;
using System.Runtime.CompilerServices;
using EMI.Steam;
using Steamworks;

[assembly: InternalsVisibleTo("SteamProbe")]

namespace EMI.Steamworks;

/// <summary>
/// Construct after SteamAPI.Init and dispose before SteamAPI.Shutdown.
/// Set ownCallbacks to true only if this adapter should pump SteamAPI for the entire application.
/// </summary>
public sealed class SteamworksSockets : ISteamSocketApi
{
    private readonly ConcurrentQueue<SteamStatus> _events = new();
    private static SteamworksSockets? _active;
    private Exception? _error;
    private readonly SteamNetworkingConfigValue_t[] _config = [StatusOption()];
    private readonly IntPtr[] _messages = new IntPtr[64];
    private readonly bool _ownCallbacks;

    public SteamworksSockets(bool ownCallbacks = false)
    {
        _ownCallbacks = ownCallbacks;
        if (Interlocked.CompareExchange(ref _active, this, null) != null)
            throw new InvalidOperationException("Share one SteamworksSockets instance for all listeners and clients");
    }

    // Register the callback with each channel at creation so an early state change cannot be missed.
    // Avoid Callback<T>'s runtime Type-based marshalling, which requires dynamic code in Steamworks.NET 2024.8.
    internal static unsafe SteamNetworkingConfigValue_t StatusOption() => new()
    {
        m_eValue = ESteamNetworkingConfigValue.k_ESteamNetworkingConfig_Callback_ConnectionStatusChanged,
        m_eDataType = ESteamNetworkingConfigDataType.k_ESteamNetworkingConfig_Ptr,
        m_val = new() { m_functionPtr = (IntPtr)(delegate* unmanaged[Cdecl]<IntPtr, void>)&Dispatch }
    };

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void Dispatch(IntPtr data)
    {
        var sockets = Volatile.Read(ref _active);
        if (sockets == null) return;
        try { sockets.OnStatus(Marshal.PtrToStructure<SteamNetConnectionStatusChangedCallback_t>(data)); }
        catch (Exception ex) { Interlocked.CompareExchange(ref sockets._error, ex, null); }
    }

    private void OnStatus(SteamNetConnectionStatusChangedCallback_t change)
    {
        var info = change.m_info;
        SteamState state;
        switch (info.m_eState)
        {
            case ESteamNetworkingConnectionState.k_ESteamNetworkingConnectionState_Connecting:
                state = SteamState.Connecting;
                break;
            case ESteamNetworkingConnectionState.k_ESteamNetworkingConnectionState_Connected:
                state = SteamState.Connected;
                break;
            case ESteamNetworkingConnectionState.k_ESteamNetworkingConnectionState_ClosedByPeer:
            case ESteamNetworkingConnectionState.k_ESteamNetworkingConnectionState_ProblemDetectedLocally:
                state = SteamState.Closed;
                break;
            default: return;
        }
        ulong remote = info.m_identityRemote.m_eType == ESteamNetworkingIdentityType.k_ESteamNetworkingIdentityType_SteamID
            ? info.m_identityRemote.GetSteamID64() : 0;
        _events.Enqueue(new((uint)change.m_hConn, (uint)info.m_hListenSocket, remote, state));
    }

    public int MaxMessage => Constants.k_cbMaxSteamNetworkingSocketsMessageSizeSend;

    public uint CreateListenSocketP2P(int port) =>
        (uint)SteamNetworkingSockets.CreateListenSocketP2P(port, _config.Length, _config);

    public uint ConnectP2P(ulong steamId, int port)
    {
        var identity = new SteamNetworkingIdentity();
        identity.SetSteamID64(steamId);
        return (uint)SteamNetworkingSockets.ConnectP2P(ref identity, port, _config.Length, _config);
    }

    public bool AcceptConnection(uint connection) =>
        SteamNetworkingSockets.AcceptConnection((HSteamNetConnection)connection) == EResult.k_EResultOK;

    public void CloseConnection(uint connection) =>
        SteamNetworkingSockets.CloseConnection((HSteamNetConnection)connection, 1000, "Session closed", false);
    public void CloseListenSocket(uint listener) =>
        SteamNetworkingSockets.CloseListenSocket((HSteamListenSocket)listener);

    public unsafe SteamSend Send(uint connection, ReadOnlySpan<byte> packet, bool reliable)
    {
        int flags = reliable ? Constants.k_nSteamNetworkingSend_ReliableNoNagle :
            Constants.k_nSteamNetworkingSend_UnreliableNoNagle;
        fixed (byte* bytes = packet)
        {
            var result = SteamNetworkingSockets.SendMessageToConnection((HSteamNetConnection)connection,
                (IntPtr)bytes, (uint)packet.Length, flags, out _);
            return result switch
            {
                EResult.k_EResultOK => SteamSend.Sent,
                EResult.k_EResultLimitExceeded => SteamSend.Busy,
                _ => SteamSend.Failed
            };
        }
    }

    public void Poll(Action<SteamStatus> report)
    {
        if (_ownCallbacks) SteamAPI.RunCallbacks();
        else SteamNetworkingSockets.RunCallbacks();
        Drain(report);
    }

    internal void Drain(Action<SteamStatus> report)
    {
        if (Interlocked.Exchange(ref _error, null) is { } error) throw new IOException("Steam status callback failed", error);
        while (_events.TryDequeue(out var status)) report(status);
    }

    public bool Receive(uint connection, Action<ReadOnlyMemory<byte>> receive, int maximum)
    {
        int count = SteamNetworkingSockets.ReceiveMessagesOnConnection((HSteamNetConnection)connection,
            _messages, Math.Min(_messages.Length, maximum));
        if (count < 0) return false;
        try
        {
            for (int i = 0; i < count; ++i)
            {
                var message = SteamNetworkingMessage_t.FromIntPtr(_messages[i]);
                if (message.m_cbSize < 1 || message.m_cbSize > MaxMessage || message.m_pData == IntPtr.Zero)
                    return false;
                var buffer = ArrayPool<byte>.Shared.Rent(message.m_cbSize);
                try
                {
                    Marshal.Copy(message.m_pData, buffer, 0, message.m_cbSize);
                    receive(buffer.AsMemory(0, message.m_cbSize));
                }
                finally { ArrayPool<byte>.Shared.Return(buffer); }
            }
            return true;
        }
        finally
        {
            for (int i = 0; i < count; ++i) SteamNetworkingMessage_t.Release(_messages[i]);
        }
    }

    public void Dispose() => Interlocked.CompareExchange(ref _active, null, this);
}
