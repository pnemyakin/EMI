using EMI;
using SmartPackager;
using Probe.Lobby;

#if PROBE_CODEC
[assembly: PackCodec(typeof(Badge), typeof(BadgeCodec), 2, 1, PayloadLifetime.Independent)]
#else
[assembly: PackCodec(typeof(Badge), typeof(BadgeCodec), 1, 1, PayloadLifetime.Independent)]
#endif

namespace Probe.Lobby;

#if PROBE_CONTRACT
[RpcContract("Probe.Lobby.Renamed")]
#else
[RpcContract]
#endif
public interface ILobby
{
    Task<Invite> Join(Invite request);
}

public sealed class Invite
{
    public string? Name;
    public Card Profile;
}

public struct Card
{
#if PROBE_WIDTH
    public uint Level;
#elif PROBE_RENAME
    public ushort Grade;
#else
    public ushort Level;
#endif
    public Badge Icon;
}

public readonly record struct Badge(byte Code);
public static class BadgeCodec
{
    public static void Write(ref WireWriter writer, Badge badge) => writer.Take(1)[0] = badge.Code;
    public static Badge Read(scoped ref WireReader reader) => new(reader.Take(1)[0]);
}
