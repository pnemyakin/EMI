using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace EMI
{
    using NGC;

    /// <summary>
    /// База клиента EMI, была создана, так как имеется несколько классов/типов клиентов
    /// </summary>
    public abstract class AClient
    {
        /// <summary>Предельное время отправки RPC и ожидания ответа.</summary>
        public System.TimeSpan ReturnTimeout { get; set; } = System.TimeSpan.FromSeconds(30);

        internal static INGCArray FailureResponse(int callId)
        {
            var packet = new EasyArray(1 + DPack.sizeof_DRPCReturned);
            packet.Bytes[0] = (byte)PacketType.RPC_Failed;
            DPack.DRPCReturned.PackUP(packet.Bytes, 1, callId);
            return packet;
        }

        internal void CompleteReturn(INGCArray array, bool failed)
        {
            var payload = array.Bytes.AsSpan(array.Offset, array.Length - array.Offset);
            DPack.DRPCReturned.UnPack(payload, out int callId);
            if (!RPCReturn.TryRemove(callId, out var handle)) return;
            if (!failed)
                handle.ResultData = new EasyArray(payload.Slice(DPack.sizeof_DRPCReturned).ToArray());
            handle.Failed = failed;
            handle.Semaphore.Release();
        }

        internal ConcurrentDictionary<int, RCWaitHandle> RPCReturn { get; set; }
        /// <summary>
        /// Массив запросов на ожидание ответа (возврат значения)
        /// </summary>
        internal abstract Task Send(INGCArray array, bool guaranteed, CancellationToken token);

        /// <summary>
        /// Определяет, отправлять ли guaranteed RPC-вызов как упорядоченный (RPC_Ordered), и по какому каналу.
        /// База: не упорядочивать (нулевой overhead). Переопределяется в <see cref="Client"/>.
        /// </summary>
        /// <param name="methodId">ID вызываемого метода</param>
        /// <param name="guaranteed">является ли вызов гарантированным (ordering только для guaranteed)</param>
        /// <param name="channel">номер канала упорядочивания (если вернул true)</param>
        /// <returns>true — слать как RPC_Ordered с seq по каналу</returns>
        internal virtual bool TryGetOrderedChannel(long methodId, bool guaranteed, out byte channel)
        {
            channel = 0;
            return false;
        }

        /// <summary>
        /// Выдаёт следующий 16-битный seq для канала отправки (монотонно, с wrap).
        /// Вызывается только когда <see cref="TryGetOrderedChannel"/> вернул true.
        /// </summary>
        internal virtual short NextOrderedSeq(byte channel) => 0;
    }
}