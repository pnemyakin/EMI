using System;

namespace EMI.Handshake
{
    /// <summary>
    /// Константы и типы EMI-уровневого handshake протокола (согласование версии
    /// библиотеки, версии игры и возможностей до начала RPC-трафика).
    /// </summary>
    public static class EMIProtocol
    {
        /// <summary>
        /// Магическое число EMI-handshake (отличает EMI-пир от чужого протокола/мусора).
        /// Отдельное от middleware-magic (0xE14D), чтобы не путать слои.
        /// </summary>
        public const ushort Magic = 0xE117;

        /// <summary>
        /// Версия EMI RPC-протокола (wire-формат заголовков и handshake).
        /// Проверяется на ТОЧНОЕ равенство — межверсионная совместимость не поддерживается.
        /// Инкрементировать при любом изменении формата пакетов на проводе.
        /// </summary>
        public const byte ProtocolVersion = 2;

        /// <summary>Тип сообщения в handshake.</summary>
        internal enum MessageType : byte
        {
            /// <summary>Hello: версия + возможности + версия игры.</summary>
            Hello = 1,
            /// <summary>Accept: финальное подтверждение инициатора (handshake успешен).</summary>
            Accept = 2,
            /// <summary>Reject: отказ с причиной.</summary>
            Reject = 3,
        }
    }

    /// <summary>
    /// Возможности EMI-линка, согласуемые в handshake. Стороны берут пересечение
    /// (что поддерживают обе). Неизвестные биты игнорируются (forward-compat).
    /// </summary>
    [Flags]
    public enum EMICapabilities : ulong
    {
        /// <summary>Базовый набор без опциональных возможностей.</summary>
        None = 0,
        /// <summary>Строгая очерёдность guaranteed-RPC (seq + reorder-буфер по каналам).</summary>
        OrderedRpc = 1UL << 0,
    }

    /// <summary>
    /// Причина отказа в handshake. Разделяет несовместимость библиотеки и игры,
    /// чтобы в логе было видно, что именно не сошлось.
    /// </summary>
    public enum HandshakeRejectReason : byte
    {
        /// <summary>Неизвестная/неуказанная причина.</summary>
        Unknown = 0,
        /// <summary>Версия протокола библиотеки не совпала (точное равенство).</summary>
        LibraryVersionMismatch = 1,
        /// <summary>Версия игры отклонена политикой согласования.</summary>
        GameVersionRejected = 2,
        /// <summary>Пир не поддерживает обязательную для нас возможность.</summary>
        RequiredCapabilityMissing = 3,
        /// <summary>Пакет handshake повреждён/не EMI/неожиданного вида.</summary>
        MalformedHandshake = 4,
        /// <summary>Истёк таймаут ожидания handshake.</summary>
        Timeout = 5,
    }
}
