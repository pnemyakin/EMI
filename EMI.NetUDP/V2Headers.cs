using System;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;

namespace EMI.NetUDP
{
    /// <summary>
    /// Заголовки датаграмм EMI.NetUDP, версия 4. Все структуры little-endian, packed.
    /// Используем uint для sequence (4 млрд номеров вместо 65к у v1).
    /// </summary>
    internal static class V2Headers
    {
        // ── Sizes ──────────────────────────────────────────────────────────────

        /// <summary>Reliable header: [type:1][seq:4] = 5 байт</summary>
        public const int ReliableHeaderSize = 5;

        /// <summary>Fragment header: [msgId:4][fragIdx:4][fragCount:4][stride:2] = 14 байт</summary>
        public const int FragmentHeaderSize = 14;

        /// <summary>ACK base: [type:1][ackSeq:4][ackBits:8][sackCount:1][ackDelayMs:2] = 16 байт</summary>
        public const int AckBaseSize = 16;

        /// <summary>SACK range: [start:4][end:4] = 8 байт</summary>
        public const int SackRangeSize = 8;

        /// <summary>Connection packet: [type:1][version:2][token:8] = 11 байт</summary>
        public const int ConnectionRequestSize = 11;

        /// <summary>Connection accept: [type:1][token:8] = 9 байт</summary>
        public const int ConnectionAcceptSize = 9;

        /// <summary>Ping/Pong: [type:1][pingId:2][timestamp:8] = 11 байт</summary>
        public const int PingSize = 11;

        /// <summary>NACK base: [type:1][count:2] = 3, + count*4 для seq</summary>
        public const int NackBaseSize = 3;

        // Request/confirm: type + version + client nonce + cookie (zero in request).
        // Challenge/accept: type + client nonce + cookie/session token.
        public const int HelloSize = ConnectionRequestSize + sizeof(ulong) + 4;
        public const int ReplySize = ConnectionAcceptSize + sizeof(ulong) + 4;

        internal static ulong RandomToken()
        {
            byte[] bytes = new byte[sizeof(ulong)];
            System.Security.Cryptography.RandomNumberGenerator.Fill(bytes);
            return ReadUInt64(bytes, 0);
        }

        // ── Write Helpers ──────────────────────────────────────────────────────

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteUInt16(byte[] buf, int offset, ushort value) =>
            BinaryPrimitives.WriteUInt16LittleEndian(buf.AsSpan(offset, sizeof(ushort)), value);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteUInt32(byte[] buf, int offset, uint value) =>
            BinaryPrimitives.WriteUInt32LittleEndian(buf.AsSpan(offset, sizeof(uint)), value);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteUInt64(byte[] buf, int offset, ulong value) =>
            BinaryPrimitives.WriteUInt64LittleEndian(buf.AsSpan(offset, sizeof(ulong)), value);

        // ── Read Helpers ───────────────────────────────────────────────────────

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static ushort ReadUInt16(byte[] buf, int offset) =>
            BinaryPrimitives.ReadUInt16LittleEndian(buf.AsSpan(offset, sizeof(ushort)));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static uint ReadUInt32(byte[] buf, int offset) =>
            BinaryPrimitives.ReadUInt32LittleEndian(buf.AsSpan(offset, sizeof(uint)));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static ulong ReadUInt64(byte[] buf, int offset) =>
            BinaryPrimitives.ReadUInt64LittleEndian(buf.AsSpan(offset, sizeof(ulong)));

        // ── Reliable Header ────────────────────────────────────────────────────

        /// <summary>
        /// Пишет заголовок надёжного пакета: [type:1][seq:4]
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteReliableHeader(byte[] buf, int offset, V2PacketType type, uint seq)
        {
            buf[offset] = (byte)type;
            WriteUInt32(buf, offset + 1, seq);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void ReadReliableHeader(byte[] buf, int offset, out V2PacketType type, out uint seq)
        {
            type = (V2PacketType)buf[offset];
            seq = ReadUInt32(buf, offset + 1);
        }

        // ── Fragment Header ────────────────────────────────────────────────────

        /// <summary>
        /// Пишет заголовок фрагмента: [msgId:4][fragIdx:4][fragCount:4][stride:2]
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteFragmentHeader(byte[] buf, int offset, uint msgId, int fragIdx, int fragCount, ushort stride)
        {
            WriteUInt32(buf, offset, msgId);
            WriteUInt32(buf, offset + 4, checked((uint)fragIdx));
            WriteUInt32(buf, offset + 8, checked((uint)fragCount));
            WriteUInt16(buf, offset + 12, stride);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void ReadFragmentHeader(byte[] buf, int offset, out uint msgId, out int fragIdx, out int fragCount)
        {
            msgId = ReadUInt32(buf, offset);
            fragIdx = checked((int)ReadUInt32(buf, offset + 4));
            fragCount = checked((int)ReadUInt32(buf, offset + 8));
        }

        // ── ACK Packet ─────────────────────────────────────────────────────────

        /// <summary>
        /// Пишет ACK пакет [type:1][ackSeq:4][ackBits:8][sackCount:1][ackDelayMs:2]
        /// Длина = AckBaseSize + sackCount * SackRangeSize
        /// </summary>
        public static int WriteAck(byte[] buf, int offset, uint ackSeq, ulong ackBits, SackRange[] sackRanges, int sackCount, ushort delayMs = 0)
        {
            buf[offset] = (byte)V2PacketType.Ack;
            WriteUInt32(buf, offset + 1, ackSeq);
            WriteUInt64(buf, offset + 5, ackBits);
            buf[offset + 13] = (byte)sackCount;
            WriteUInt16(buf, offset + 14, delayMs);

            int pos = offset + AckBaseSize;
            for (int i = 0; i < sackCount; i++)
            {
                WriteUInt32(buf, pos, sackRanges[i].Start);
                WriteUInt32(buf, pos + 4, sackRanges[i].End);
                pos += SackRangeSize;
            }
            return pos - offset;
        }

        // Borrow the bounded range payload only for synchronous ACK processing.
        // Partial trailing ranges and excess counts are ignored as before.
        internal static SackRanges ReadAck(ReadOnlySpan<byte> data, out uint sequence, out ulong bits, out ushort delay)
        {
            var header = data[..AckBaseSize];
            sequence = BinaryPrimitives.ReadUInt32LittleEndian(header[1..]);
            bits = BinaryPrimitives.ReadUInt64LittleEndian(header[5..]);
            delay = BinaryPrimitives.ReadUInt16LittleEndian(header[14..]);
            return new SackRanges(data[AckBaseSize..], header[13]);
        }

        // The lowest set bit is the newest remaining acknowledgement.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static uint TakeAckBit(uint sequence, ref ulong bits)
        {
            int bit = System.Numerics.BitOperations.TrailingZeroCount(bits);
            bits &= bits - 1;
            return unchecked(sequence - 1u - (uint)bit);
        }

        // ── Connection Request ─────────────────────────────────────────────────

        public static void WriteConnectionRequest(byte[] buf, int offset, ushort version, ulong token)
        {
            buf[offset] = (byte)V2PacketType.ConnectionRequest;
            WriteUInt16(buf, offset + 1, version);
            WriteUInt64(buf, offset + 3, token);
        }

        public static void ReadConnectionRequest(byte[] buf, int offset, out ushort version, out ulong token)
        {
            version = ReadUInt16(buf, offset + 1);
            token = ReadUInt64(buf, offset + 3);
        }

        // ── Connection Accept ──────────────────────────────────────────────────

        public static void WriteConnectionAccept(byte[] buf, int offset, ulong token)
        {
            buf[offset] = (byte)V2PacketType.ConnectionAccept;
            WriteUInt64(buf, offset + 1, token);
        }

        public static ulong ReadConnectionAcceptToken(byte[] buf, int offset)
        {
            return ReadUInt64(buf, offset + 1);
        }

        // ── Ping / Pong ────────────────────────────────────────────────────────

        public static void WritePing(byte[] buf, int offset, ushort pingId, long timestamp)
        {
            buf[offset] = (byte)V2PacketType.Ping;
            WriteUInt16(buf, offset + 1, pingId);
            WriteUInt64(buf, offset + 3, (ulong)timestamp);
        }

        public static void WritePong(byte[] buf, int offset, ushort pingId, long echoTimestamp)
        {
            buf[offset] = (byte)V2PacketType.Pong;
            WriteUInt16(buf, offset + 1, pingId);
            WriteUInt64(buf, offset + 3, (ulong)echoTimestamp);
        }

        public static void ReadPing(byte[] buf, int offset, out ushort pingId, out long timestamp)
        {
            pingId = ReadUInt16(buf, offset + 1);
            timestamp = (long)ReadUInt64(buf, offset + 3);
        }

        // ── NACK ───────────────────────────────────────────────────────────────

        /// <summary>
        /// Пишет NACK пакет: [type:1][count:2][seq0:4][seq1:4]...
        /// </summary>
        public static int WriteNack(byte[] buf, int offset, uint[] sequences, int count)
        {
            buf[offset] = (byte)V2PacketType.Nack;
            WriteUInt16(buf, offset + 1, (ushort)count);
            int pos = offset + NackBaseSize;
            for (int i = 0; i < count; i++)
            {
                WriteUInt32(buf, pos, sequences[i]);
                pos += 4;
            }
            return pos - offset;
        }

        public static void ReadNack(byte[] buf, int offset, int length, out uint[] sequences)
        {
            int count = ReadUInt16(buf, offset + 1);
            int available = (length - NackBaseSize) / 4;
            count = Math.Min(count, available);
            count = Math.Min(count, V2Constants.MaxNackSequences);

            sequences = new uint[count];
            int pos = offset + NackBaseSize;
            for (int i = 0; i < count; i++)
            {
                sequences[i] = ReadUInt32(buf, pos);
                pos += 4;
            }
        }
    }

    internal readonly ref struct SackRanges
    {
        private readonly ReadOnlySpan<byte> _data;
        internal int Length => _data.Length / V2Headers.SackRangeSize;

        internal SackRanges(ReadOnlySpan<byte> data, byte declared)
        {
            int count = Math.Min((int)declared, V2Constants.MaxSackRanges);
            count = Math.Min(count, data.Length / V2Headers.SackRangeSize);
            _data = data[..(count * V2Headers.SackRangeSize)];
        }

        internal SackRange this[int index]
        {
            get
            {
                var range = _data.Slice(checked(index * V2Headers.SackRangeSize), V2Headers.SackRangeSize);
                return new SackRange(BinaryPrimitives.ReadUInt32LittleEndian(range),
                    BinaryPrimitives.ReadUInt32LittleEndian(range[4..]));
            }
        }
    }

    /// <summary>
    /// Диапазон подтверждённых sequence для SACK
    /// </summary>
    internal struct SackRange
    {
        public uint Start;
        public uint End;

        public SackRange(uint start, uint end)
        {
            Start = start;
            End = end;
        }
    }
}
