using System.Net;

namespace EMI.Network.NetTCPV3
{
    internal static class Utilities
    {
        public static IPEndPoint ParseIPAddress(string address)
        {
            string[] adds = address.Split('#');
            string host = adds[0].Trim();
            IPAddress ip;
            switch (host.ToLowerInvariant())
            {
                case "any":
                    ip = IPAddress.Any;
                    break;
                case "ipv6any":
                    ip = IPAddress.IPv6Any;
                    break;
                case "localhost":
                    ip = IPAddress.Loopback;
                    break;
                case "ipv6localhost":
                    ip = IPAddress.IPv6Loopback;
                    break;
                default:
                    ip = IPAddress.Parse(host);
                    break;
            }
            return new IPEndPoint(ip, ushort.Parse(adds[1].Trim()));
        }
    }
}
