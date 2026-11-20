namespace EMI
{
    internal enum PacketType : byte
    {
        None,

        Ping_Send,
        Ping_Receive,

        RPC_Simple,
        RPC_Return,
        RPC_Returned,
        RPC_Forwarding,

        /// <summary>
        /// Упорядоченный guaranteed-RPC: заголовок [channelId:1][seq:2] перед methodId.
        /// Приёмник переупорядочивает по seq в рамках канала (см. OrderedReorderBuffer).
        /// </summary>
        RPC_Ordered,
        RPC_Failed,
    }
}
