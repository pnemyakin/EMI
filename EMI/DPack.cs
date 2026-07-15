using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using SmartPackager;

namespace EMI
{
    internal static class DPack
    {
        public static Packager.M<DateTime> DPing = Packager.Create<DateTime>();
        public const int sizeof_DPing = 8;

        /// <summary>
        /// Формат простого RPC-вызова (без ReturnWait): только method ID (64-bit)
        /// </summary>
        public static Packager.M<long> DRPC = Packager.Create<long>();
        public const int sizeof_DRPC = 8;

        /// <summary>
        /// Формат RPC_Return запроса: method ID (64-bit) + call ID (32-bit)
        /// </summary>
        public static Packager.M<long, int> DRPCReturn = Packager.Create<long, int>();
        public const int sizeof_DRPCReturn = 12;

        /// <summary>
        /// Формат RPC_Returned ответа: только call ID (32-bit)
        /// </summary>
        public static Packager.M<int> DRPCReturned = Packager.Create<int>();
        public const int sizeof_DRPCReturned = 4;

        public static Packager.M<bool, long> DForwarding = Packager.Create<bool, long>();
        public const int sizeof_DForwarding = 9;

        /// <summary>
        /// Формат упорядоченного RPC (RPC_Ordered): channel (8-bit) + seq (16-bit) + method ID (64-bit).
        /// seq — short с wrap-арифметикой (RFC 1982), сравнение через (short)(a-b).
        /// </summary>
        public static Packager.M<byte, short, long> DRPCOrdered = Packager.Create<byte, short, long>();
        public const int sizeof_DRPCOrdered = 11;

        /// <summary>
        /// Только упорядочивающая часть заголовка RPC_Ordered: channel (8-bit) + seq (16-bit).
        /// Снимается на приёме до маршрутизации в reorder-буфер; methodId читает уже DispatchRPCRun.
        /// </summary>
        public static Packager.M<byte, short> DOrderHeader = Packager.Create<byte, short>();
        public const int sizeof_DOrderHeader = 3;
    }
}
