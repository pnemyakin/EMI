using EMI;
namespace Probe.Contracts;

[RpcContract]
public interface IMovement
{
#if PROBE_ROLES
    void Move(int id, float y, float x, float z);
#else
    void Move(int id, float x, float y, float z);
#endif
    Task<int> Count();
    Task<Player> Echo(Player value);
}

public sealed class Player
{
    public string? Name;
    public int[]? Slots;
    public float Health;
}
