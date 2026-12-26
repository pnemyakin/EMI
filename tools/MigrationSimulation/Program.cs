using System.Globalization;
using EMI;
using EMI.Replication.Migration;
using SmartPackager;
using SmartPackager.Generated;

[assembly: PackRoot(typeof(int), "Ammo")]

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
var output = args.Length == 0 ? Console.Out : new StreamWriter(args[0]);
await using var file = args.Length > 0 ? output : null;
output.WriteLine("case,policy,seed,roster_version,roster,candidates,network,disconnect_ms,player,attempt,delay_ms,losses,late,confirmed_host,epoch,revision,available,recovery_ms,rollback,actions,replays,changed,failure,ammo,trace");
foreach (var scenario in new Scenario[]
{
    new("handoff-two", 2, "12", Planned:true),
    new("loss-two", 2, "2", HostDown:true),
    new("partition-three", 3, "1|23"),
    new("partition-four", 4, "14|23"),
    new("host-has-majority", 3, "13|2", Retain:true),
    new("one-way", 3, "123", Retain:true, Asymmetric:true),
    new("successor-not-listening", 3, "23", HostDown:true, Refused:2),
    new("incomplete-successor", 3, "23", HostDown:true, Partial:2),
    new("no-full-successor", 2, "2", HostDown:true, Partial:2),
    new("old-host-returns", 3, "23", HostDown:true, Return:true),
    new("late-vote", 3, "23", HostDown:true, Delayed:true),
    new("lobby-unreachable", 3, "23", HostDown:true, LobbyDown:true),
    new("before-command", 3, "23", HostDown:true),
    new("before-response", 3, "23", HostDown:true, Applied:true),
    new("confirmed-before-response", 3, "23", HostDown:true, Applied:true, Committed:true),
    new("single-datagram", 3, "123", Retain:true, NoElection:true),
    new("guest-leaves", 3, "12", Retain:true, NoElection:true),
    new("match-ended", 3, "123", Retain:true, NoElection:true)
})
foreach (bool lobby in new[] { false, true })
foreach (int seed in new[] { 1, 7, 42 })
{
    var time = new Timeline();
    var roster = new Roster(4, Enumerable.Range(1, scenario.Count).Select(i => new Participant(i, true)).ToArray());
    var host = roster.Session(Guid.Parse("ed67a2fa-aeb3-4dcc-a560-79f388b9734d"), 1);
    var battle = new Battle();
    if (scenario.Applied) battle.Shoot(801);
    var initial = WorldImage<int>.Capture(host, scenario.Committed ? 43 : 42, NetworkConfiguration.Empty,
        MigrationSimulationPacks.Ammo, scenario.Committed ? battle.Ammo : 10);
    var durable = new Dictionary<int, WorldHead>();
    var stores = Enumerable.Range(0, scenario.Count + 1).Select(i =>
        new WitnessStore(roster, initial.Head, h => durable[i] = h)).ToArray();
    string rosterList = string.Join('-', roster.Members.Select(p => p.Player));
    var nodes = new List<Node>();
    for (int id = 1; id <= scenario.Count; ++id)
    {
        var route = new Route(id, scenario, time, seed);
        IMigrationWitness Open(int voter) => new Link(voter, route, stores[voter].Open((prior, next) =>
            !scenario.Retain && prior == initial.Head && next.Session.Host != 1 &&
            scenario.Partial != next.Session.Host && scenario.Refused != next.Session.Host));
        var authority = lobby ? Authority.Lobby(roster, Open(0)) :
            Authority.Majority(roster, roster.Members.ToDictionary(p => p.Player, p => Open((int)p.Player)));
        var game = new CooperativeSession<int>(id, roster, authority, initial, time);
        var node = new Node(game, route, authority, battle.Ammo);
        game.HostChanged += e => { ++node.Changed; node.Observed = e.Current; };
        game.RecoveryFailed += error => node.Failure = error.Code.ToString();
        if (id == scenario.Partial)
        {
            using var partial = new WorldTransfer<int>(MigrationSimulationPacks.Ammo, initial.Head, initial.Length, initial.Length);
            partial.Append(0, initial.Bytes[..^1]);
            try { partial.Finish(); throw new InvalidOperationException("Applied a truncated checkpoint"); }
            catch (InvalidDataException) { node.Full = false; }
        }
        nodes.Add(node);
    }

    var successfulHosts = new HashSet<long>();
    void Check(bool ok, string detail)
    {
        if (!ok) throw new InvalidOperationException($"{scenario.Name} lobby={lobby} seed={seed}: {detail}");
    }
    var timeout = TimeSpan.FromMilliseconds(750);
    foreach (bool healed in new[] { false, true })
    {
        int phaseStart = healed ? 3000 : 1000;
        time.Run([time.Delay(phaseStart - time.Now)]);
        foreach (var node in nodes)
        {
            node.Route.Healed = healed;
            node.Route.Trace.Clear();
            node.Route.Losses = node.Route.Late = node.Elapsed = node.Recovery = 0;
            node.Failure = "";
            node.Active = false;
        }
        async Task Visit(Node node)
        {
            var route = node.Route;
            var game = node.Game;
            bool present = route.Visible(route.Player);
            var offers = nodes.Where(n => n.Route.Player != 1 && route.Visible(n.Route.Player))
                .Select(n => new HostCandidate(n.Route.Player, n.Route.Player != scenario.Refused, n.Full ? initial.Head : null))
                .ToArray();
            node.Candidates = string.Join('-', offers.Select(o => o.Player +
                (o.CompleteWorld == null ? "partial" : o.Listening ? "" : "refused")));
            if (!present || scenario.Name == "match-ended") return;
            if (scenario.Name == "single-datagram" && !healed && route.Player == 2)
            {
                ++route.Losses;
                route.Trace.Add("1000/packet/drop");
                await time.Delay(30);
            }
            if (game.Head.Session.Epoch != 1)
            {
                node.Active = route.Visible((int)game.Head.Session.Host) && await node.Authority.ReadAsync() == game.Head;
            }
            else if (!scenario.NoElection && (scenario.Planned || !route.Visible(1) || healed && !scenario.Retain))
            {
                if (!healed && !scenario.Planned) await time.Delay(400);
                node.Active = await game.RecoverAsync(1, scenario.Planned ? RecoveryCause.Planned : RecoveryCause.HostLost,
                    offers, async (plan, token) =>
                    {
                        int successor = (int)plan.Target.Session.Host;
                        if (!route.Visible(successor)) throw new IOException("Unreachable successor");
                        int setup = 15 + route.Latency(successor) + route.Latency(successor);
                        route.Trace.Add($"{time.Now}/connect{successor}/{setup}");
                        await time.Delay(setup);
                        token.ThrowIfCancellationRequested();
                        if (plan.World != initial.Restore()) throw new InvalidOperationException("Incorrect world applied");
                        node.Ammo = plan.World;
                        return new Reconnected(plan.Target.Session, plan.Target.ContractHash);
                    }, timeout);
                if (node.Active) node.Recovery = time.Now - 1000;
            }
            else if (game.Paused)
            {
                node.Active = await game.ResumeAsync(new Reconnected(host, initial.Head.ContractHash), initial, timeout);
                if (node.Active) node.Recovery = time.Now - 1000;
            }
            else node.Active = await node.Authority.ReadAsync() == game.Head;
            node.Elapsed = time.Now - phaseStart;
        }
        time.Run(nodes.Select(Visit));
        foreach (var node in nodes)
        {
            var game = node.Game;
            var route = node.Route;
            if (node.Changed > 0) successfulHosts.Add(node.Observed);
            Check(node.Changed <= 1 && node.Changed == game.Head.Session.Epoch - 1 &&
                game.Head.Revision == initial.Head.Revision, "Wrong event count or checkpoint");
            Check(!node.Active || !game.Paused, "Paused player advanced");
            string network = healed ? "healed" : scenario.Asymmetric ? "1->2 lost" : scenario.Groups;
            output.WriteLine(string.Join(',', scenario.Name, lobby ? "lobby" : "majority", seed, roster.Version,
                rosterList, node.Candidates, network, 1000, route.Player, healed ? "healed" : "partition",
                node.Elapsed, route.Losses, route.Late, game.Head.Session.Host, game.Head.Session.Epoch,
                game.Head.Revision, node.Active, node.Recovery, node.Ammo - battle.Ammo, battle.Actions, battle.Replays,
                node.Changed, node.Failure, node.Ammo, string.Join(';', route.Trace)));
        }
        Check(nodes.Where(n => n.Active).Select(n => n.Game.Head).Distinct().Count() <= 1, "Split history");
        bool possible = !scenario.Retain && scenario.Name != "no-full-successor" &&
            (lobby ? !scenario.LobbyDown : scenario.Planned || scenario.Count == 3 || healed && !scenario.HostDown);
        Check(possible == (successfulHosts.Count == 1), "Unexpected availability after loss or healing");
        if (healed && possible)
        {
            Check(nodes.Where(n => n.Route.Visible(n.Route.Player)).All(n => n.Active && n.Changed == 1),
                "A returning player did not agree");
            Check(durable.Values.Count(h => h.Session.Host == successfulHosts.Single()) >= (lobby ? 1 : scenario.Count / 2 + 1),
                "No durable quorum");
        }
        if (healed && scenario.Retain && scenario.Name != "match-ended")
            Check(nodes.All(n => n.Active && n.Changed == 0), "Expected original host to remain available");
        Check(battle.Actions == (scenario.Applied ? 1 : 0) && battle.Replays == 0, "Shot replay");
    }
    Check(successfulHosts.Count <= 1, "Independent hosts");
    if (successfulHosts.Count == 1)
        Check(successfulHosts.Single() == (scenario.Refused == 2 || scenario.Partial == 2 ? 3 : 2), "Ineligible candidate");
}
await output.FlushAsync();

sealed record Scenario(string Name, int Count, string Groups, bool Planned = false, bool HostDown = false,
    bool Retain = false, bool Asymmetric = false, int Refused = 0, int Partial = 0, bool Return = false,
    bool Delayed = false, bool Applied = false, bool NoElection = false, bool LobbyDown = false, bool Committed = false);

sealed class Battle
{
    private readonly HashSet<int> _applied = [];
    internal int Ammo { get; private set; } = 10;
    internal int Actions => _applied.Count;
    internal int Replays { get; private set; }
    internal void Shoot(int action)
    {
        if (!_applied.Add(action)) ++Replays;
        else --Ammo;
    }
}

sealed class Node(CooperativeSession<int> game, Route route, Authority authority, int ammo)
{
    internal readonly CooperativeSession<int> Game = game;
    internal readonly Route Route = route;
    internal readonly Authority Authority = authority;
    internal int Ammo = ammo, Changed, Elapsed, Recovery;
    internal bool Full = true, Active;
    internal long Observed;
    internal string Failure = "", Candidates = "";
}
