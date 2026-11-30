using System.Net;

namespace EMI.NetUDPv2
{
    /// <summary>
    /// Утилиты UDPv2 протокола
    /// </summary>
    internal static class V2Utilities
    {
        /// <summary>
        /// Парсит адрес формата "host#port" в IPEndPoint
        /// </summary>
        public static IPEndPoint ParseIPAddress(string address)
        {
            string[] parts = address.Split('#');
            string host = parts[0].Trim();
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
            return new IPEndPoint(ip, ushort.Parse(parts[1].Trim()));
        }
    }
}
