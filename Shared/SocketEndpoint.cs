using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;

namespace EMI.Network
{
    /// <summary>
    /// Адреса TCPv3 и UDPv2 в формате host#port.
    /// </summary>
    internal static class SocketEndpoint
    {
        public static IPEndPoint ParseRemote(string address)
        {
            var endpoint = ParseListen(address, out bool dualMode);
            if (dualMode)
                throw new System.FormatException("dualany is a server listen address.");
            return endpoint;
        }

        public static IPEndPoint ParseListen(string address, out bool dualMode)
        {
            string[] parts = address.Split('#');
            string host = parts[0].Trim();
            dualMode = false;
            IPAddress ip;
            switch (host.ToLowerInvariant())
            {
                case "any":
                    ip = IPAddress.Any;
                    break;
                case "dualany":
                    dualMode = true;
                    ip = IPAddress.IPv6Any;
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

        /// <summary>
        /// Готовит слушающий сокет к bind. В режиме dualany на Windows сокет занимает порт
        /// исключительно: без SO_EXCLUSIVEADDRUSE Windows даёт другому сокету (IPv4 или IPv6)
        /// привязаться к тому же порту, и все пакеты уходят ему, а не серверу.
        /// </summary>
        public static void PrepareListen(Socket socket, bool dualMode)
        {
            if (!dualMode)
                return;
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                socket.ExclusiveAddressUse = true;
            socket.DualMode = true;
        }

        public static string FormatRemote(IPEndPoint endpoint)
        {
            var ip = endpoint.Address;
            if (ip.IsIPv4MappedToIPv6)
                ip = ip.MapToIPv4();
            return $"{ip}#{endpoint.Port}";
        }
    }
}
