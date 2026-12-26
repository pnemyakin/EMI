using System;
using System.Buffers.Binary;
using System.Security.Cryptography;
using EMI.NGC;

namespace EMI.Network
{
    /// <summary>AES-GCM with a fresh sender salt and a bounded replay window per peer.</summary>
    public sealed class AesGcmMiddleware : IPacketMiddleware, IDisposable
    {
        /// <inheritdoc/>
        public byte Id => MiddlewareIds.AesGcm;
        /// <inheritdoc/>
        public string Name => "AES-GCM";
        /// <inheritdoc/>
        public byte Version => 2;

        internal BufferBudget Budget { get; set; }
        private const int SaltSize = 16;
        private const int HeaderSize = SaltSize + sizeof(long);
        private const int TagSize = 16;
        // 2^18 пакетов (32 КБ памяти на соединение). Дубли внутри окна молча отбрасываются,
        // пакет старше окна считается нарушением: иначе запоздавший ретрансмит reliable-пакета
        // UDP-транспорт уже подтвердил бы, а здесь он бы тихо потерялся.
        private const int Window = 1 << 18;
        private readonly ulong[] _received = new ulong[Window / 64];
        private readonly object _sendLock = new object();
        private readonly object _receiveLock = new object();
        private readonly byte[] _sendSalt = new byte[SaltSize];
        private readonly byte[] _sendKey;
        private readonly byte[] _receiveKey;
        private readonly AesGcm _sender;
        private AesGcm _receiver;
        private byte[] _peerSalt;
        private long _sent, _highest;
        private bool _disposed;

        /// <summary>For manually paired peers, supply a fresh shared secret for each connection.</summary>
        public AesGcmMiddleware(byte[] key) : this(key, key) { }

        internal AesGcmMiddleware(byte[] sendKey, byte[] receiveKey)
        {
            if (sendKey == null) throw new ArgumentNullException(nameof(sendKey));
            if (sendKey.Length != 16 && sendKey.Length != 24 && sendKey.Length != 32)
                throw new ArgumentException("Expected a 16, 24 or 32 byte AES key", nameof(sendKey));
            _sendKey = (byte[])sendKey.Clone();
            _receiveKey = (byte[])receiveKey.Clone();
            RandomNumberGenerator.Fill(_sendSalt);
            _sender = CreateCipher(_sendKey, _sendSalt);
        }

        internal IKeyExchange CreateKeyExchange() => new PreSharedKeyExchange(_sendKey);

        private static AesGcm CreateCipher(byte[] key, byte[] salt)
        {
            using var mac = new HMACSHA256(key);
            var derived = mac.ComputeHash(salt);
            try { return new AesGcm(derived, TagSize); }
            finally { CryptographicOperations.ZeroMemory(derived); }
        }

        /// <inheritdoc/>
        public INGCArray ProcessOutgoing(INGCArray input)
        {
            var data = input.Bytes.AsSpan(input.Offset, input.Length - input.Offset);
            lock (_sendLock)
            {
                if (_disposed) throw new ObjectDisposedException(nameof(AesGcmMiddleware));
                long sequence = checked(++_sent);
                var output = new PacketBuffer(checked(HeaderSize + TagSize + data.Length), Budget);
                try
                {
                    var bytes = output.Bytes.AsSpan(0, output.Length);
                    _sendSalt.CopyTo(bytes);
                    BinaryPrimitives.WriteInt64LittleEndian(bytes.Slice(SaltSize), sequence);
                    _sender.Encrypt(bytes.Slice(HeaderSize - 12, 12), data,
                        bytes.Slice(HeaderSize + TagSize), bytes.Slice(HeaderSize, TagSize));
                    return output;
                }
                catch { output.Dispose(); throw; }
            }
        }

        /// <inheritdoc/>
        /// <remarks>Возвращает null для дублей, повторов (replay) и пакетов чужого отправителя.
        /// Исключение бросается только при неверном формате или провале аутентификации.</remarks>
        public INGCArray ProcessIncoming(INGCArray input)
        {
            var bytes = input.Bytes.AsSpan(input.Offset, input.Length - input.Offset);
            if (bytes.Length < HeaderSize + TagSize) throw new InvalidOperationException("Short AES-GCM packet");
            var salt = bytes.Slice(0, SaltSize);
            long sequence = BinaryPrimitives.ReadInt64LittleEndian(bytes.Slice(SaltSize));
            lock (_receiveLock)
            {
                // Отражённый собственный пакет, пакет чужой сессии, дубль или повтор — молча отбрасываем:
                // UDP может дублировать датаграммы, и это не повод рвать соединение.
                if (_disposed || salt.SequenceEqual(_sendSalt) || (_peerSalt != null && !salt.SequenceEqual(_peerSalt)))
                    return null;
                int slot = (int)(sequence & (Window - 1));
                ulong mask = 1UL << (slot & 63);
                if (sequence <= 0 || sequence <= _highest - Window)
                    throw new InvalidOperationException("AES-GCM packet outside replay window");
                if (sequence <= _highest && (_received[slot / 64] & mask) != 0)
                    return null;

                var peerSalt = _peerSalt ?? salt.ToArray();
                var cipher = _receiver ?? CreateCipher(_receiveKey, peerSalt);
                var output = new PacketBuffer(bytes.Length - HeaderSize - TagSize, Budget);
                try
                {
                    cipher.Decrypt(bytes.Slice(HeaderSize - 12, 12), bytes.Slice(HeaderSize + TagSize),
                        bytes.Slice(HeaderSize, TagSize), output.Bytes.AsSpan(0, output.Length));
                    _receiver = cipher;
                    _peerSalt = peerSalt;
                    if (sequence > _highest)
                    {
                        if (sequence - _highest >= Window) Array.Clear(_received, 0, _received.Length);
                        else
                            for (long i = _highest; i < sequence; i++)
                            {
                                int next = (int)((i + 1) & (Window - 1));
                                _received[next / 64] &= ~(1UL << (next & 63));
                            }
                        _highest = sequence;
                    }
                    _received[slot / 64] |= mask;
                    return output;
                }
                catch (CryptographicException e)
                {
                    output.Dispose();
                    if (_receiver == null) cipher.Dispose();
                    throw new InvalidOperationException("AES-GCM authentication failed", e);
                }
                catch
                {
                    output.Dispose();
                    if (_receiver == null) cipher.Dispose();
                    throw;
                }
            }
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            lock (_sendLock)
            lock (_receiveLock)
            {
                if (_disposed) return;
                _disposed = true;
                _sender.Dispose();
                _receiver?.Dispose();
                CryptographicOperations.ZeroMemory(_sendKey);
                CryptographicOperations.ZeroMemory(_receiveKey);
            }
        }
    }
}
