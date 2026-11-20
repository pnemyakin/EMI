using System;
using System.Threading;
using System.Threading.Tasks;

namespace EMI.Indicators
{
    using NGC;
    /// <summary>
    /// Ссылка на удалённый метод
    /// </summary>
    public abstract class AIndicator
    {
        /// <summary>
        /// Глобальный счётчик для генерации уникальных call ID.
        /// </summary>
        private static int _callIdCounter = 0;

        /// <summary>
        /// айди вызываймой функции (64-битный FNV-1a хеш)
        /// </summary>
        protected internal long ID;
#if DEBUG
        /// <summary>
        /// Имя индикатора для отладки [только для DEBUG]
        /// </summary>
        internal string Name;
#endif
        /// <summary>
        /// Размер необходимый для упаковки параметров (устарел, используется для совместимости)
        /// </summary>
        protected internal abstract int Size { get; }
        /// <summary>
        /// Упаковщик (устарел, используется для совместимости)
        /// </summary>
        /// <param name="array"></param>
        protected internal abstract void PackUp(INGCArray array);
        /// <summary>
        /// Распаковщик (устарел, используется только для совместимости).
        /// Для ReturnWait результат возвращается через RCallLowPacked.
        /// </summary>
        /// <param name="array"></param>
        protected internal abstract void UnPack(INGCArray array);

        /// <summary>
        /// Вызов удалённого метода с предварительно упакованными данными.
        /// Потокобезопасный — данные передаются как параметры, не используются экземплярные поля.
        /// </summary>
        /// <param name="client">у кого вызвать</param>
        /// <param name="type">тип вызова</param>
        /// <param name="token">токен отмены</param>
        /// <param name="dataSize">размер данных параметров</param>
        /// <param name="packAction">действие для упаковки данных в массив (offset уже установлен)</param>
        /// <returns>Для ReturnWait — массив с данными ответа (вызывающая сторона распаковывает), иначе null</returns>
        internal async Task<INGCArray> RCallLowPacked(AClient client, RCType type, CancellationToken token, int dataSize, Action<INGCArray> packAction)
        {
            bool guarant = type != RCType.Fast && type != RCType.FastForwarding;
            byte packetType;
            int callId = 0;
            if (type == RCType.ReturnWait) {
                packetType = (byte)PacketType.RPC_Return;
                callId = Interlocked.Increment(ref _callIdCounter);
            }
            else if (type == RCType.FastForwarding || type == RCType.Forwarding) {
                packetType = (byte)PacketType.RPC_Forwarding;
            }
            else {
                packetType = (byte)PacketType.RPC_Simple;
            }

            byte orderChannel = 0;
            INGCArray sendArray = default;
            try
            {
                if (packetType == (byte)PacketType.RPC_Forwarding) //PACK HEADER, init array
                {
                    const int bsize = DPack.sizeof_DForwarding + 1;
                    sendArray = new NGCArray(bsize + dataSize);
                    DPack.DForwarding.PackUP(sendArray.Bytes, 1, guarant, ID);
                    sendArray.Offset += bsize;
                }
                else if (packetType == (byte)PacketType.RPC_Return)
                {
                    // RPC_Return: method ID + call ID
                    const int bsize = DPack.sizeof_DRPCReturn + 1;
                    sendArray = new NGCArray(bsize + dataSize);
                    DPack.DRPCReturn.PackUP(sendArray.Bytes, 1, ID, callId);
                    sendArray.Offset += bsize;
                }
                else if (guarant && client.TryGetOrderedChannel(ID, true, out orderChannel))
                {
                    // Упорядоченный guaranteed-вызов: [type][channel:1][seq:2][methodId:8].
                    // seq берём из per-channel счётчика отправителя; на приёме — reorder-буфер.
                    packetType = (byte)PacketType.RPC_Ordered;
                    const int bsize = DPack.sizeof_DRPCOrdered + 1;
                    sendArray = new NGCArray(bsize + dataSize);
                    sendArray.Offset += bsize;
                }
                else
                {
                    const int bsize = DPack.sizeof_DRPC + 1;
                    sendArray = new NGCArray(bsize + dataSize);
                    DPack.DRPC.PackUP(sendArray.Bytes, 1, ID);
                    sendArray.Offset += bsize;
                }
                sendArray.Bytes[0] = packetType;

                packAction?.Invoke(sendArray);
                sendArray.Offset = 0; // Offset использовался как курсор записи; данные начинаются с 0

                if (type != RCType.ReturnWait)
                {
                    token.ThrowIfCancellationRequested();
                    if (packetType == (byte)PacketType.RPC_Ordered)
                    {
                        // После назначения seq пользовательскую отмену не применяем: пропущенный seq
                        // навсегда остановил бы упорядоченный канал на приёме. Отправку прерывает только разрыв.
                        var connectionToken = ((Client)client).CancellationRun.Token;
                        DPack.DRPCOrdered.PackUP(sendArray.Bytes, 1, orderChannel, client.NextOrderedSeq(orderChannel), ID);
                        try { await client.Send(sendArray, true, connectionToken).ConfigureAwait(false); }
                        catch when (!connectionToken.IsCancellationRequested)
                        {
                            ((Client)client).Disconnect("Ordered send failed");
                            throw;
                        }
                    }
                    else await client.Send(sendArray, guarant, token).ConfigureAwait(false);
                    return null;
                }

                var connection = client is Client peer ? peer.CancellationRun.Token : CancellationToken.None;
                using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, connection);
                deadline.CancelAfter(client.ReturnTimeout);
                var handle = new RCWaitHandle(this, callId);
                var pending = client.RPCReturn;
                if (!pending.TryAdd(callId, handle))
                    throw new InvalidOperationException("RPC call ID already in use");
                try
                {
                    await client.Send(sendArray, guarant, deadline.Token).ConfigureAwait(false);
                    sendArray.Dispose();
                    sendArray = null;
                    await handle.Semaphore.WaitAsync(deadline.Token).ConfigureAwait(false);
                    if (handle.Failed)
                        throw new InvalidOperationException("Remote RPC failed");
                    return handle.ResultData;
                }
                catch (OperationCanceledException) when (deadline.IsCancellationRequested && !token.IsCancellationRequested && !connection.IsCancellationRequested)
                {
                    throw new TimeoutException("RPC response timed out");
                }
                finally
                {
                    pending.TryRemove(callId, out _);
                }
            }
            finally
            {
                sendArray?.Dispose();
            }
        }

        /// <summary>
        /// Вызов удалённого метода (устаревший метод, использует экземплярные поля).
        /// </summary>
        [Obsolete("Используйте RCallLowPacked для потокобезопасных вызовов")]
        internal async Task<INGCArray> RCallLow(AClient client, RCType type, CancellationToken token)
        {
            return await RCallLowPacked(client, type, token, Size, PackUp).ConfigureAwait(false);
        }
    }
}