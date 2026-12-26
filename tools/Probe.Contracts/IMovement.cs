using EMI;
namespace Probe.Contracts;

[RpcContract]
public interface IMovement
{
    void Move(int id, float x, float y, float z);
    Task<int> Count();
    Task<Player> Echo(Player value);
}

public sealed class Player
{
    public string? Name;
    public int[]? Slots;
    public float Health;
}
