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

// The contract must change for either a new body version or changes to
// the injected Card, even though its fields are never accessed here.
#if PROBE_BODY
[PackBody<Invite>(version: 2, lifetime: PayloadLifetime.Independent)]
#else
[PackBody<Invite>(version: 1, lifetime: PayloadLifetime.Independent)]
#endif
internal static class InviteCodec
{
    public static int Measure(ref MeasureContext c, Invite v, WireCodec<Card> profile) =>
        checked(MeasureContext.StringSize(v.Name) + profile.Measure(ref c, v.Profile));

    public static void Write(ref WireWriter w, Invite v, WireCodec<Card> profile)
    {
        w.String(v.Name);
        profile.Write(ref w, v.Profile);
    }

    public static void Read(ref WireReader r, Invite v, WireCodec<Card> profile)
    {
        v.Name = r.String();
        v.Profile = profile.Read(ref r);
    }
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
    public League Division;
}

public enum Rank : byte
{
    None = 0,
#if PROBE_ENUM
    Bronze = 2,
    Silver = 1
#else
    Bronze = 1,
    Silver = 2
#endif
}

public readonly record struct League(Rank Rank);

#if PROBE_ADAPTER
[PackAs<League, Rank>(version: 2)]
#else
[PackAs<League, Rank>(version: 1)]
#endif
internal static class LeagueFormat
{
    public static Rank ToWire(League value) => value.Rank;
    public static League FromWire(Rank rank) => new(rank);
}

public readonly record struct Badge(byte Code);
public static class BadgeCodec
{
    public static void Write(ref WireWriter writer, Badge badge) => writer.Take(1)[0] = badge.Code;
    public static Badge Read(scoped ref WireReader reader) => new(reader.Take(1)[0]);
}
