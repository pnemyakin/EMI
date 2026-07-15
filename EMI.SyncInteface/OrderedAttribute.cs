using System;

namespace EMI.SyncInterface
{
    using EMI;

    /// <summary>
    /// Включает строгую очерёдность для метода интерфейса SyncInterface: исходящие
    /// guaranteed-вызовы этого метода доставляются удалённой стороне строго по порядку.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Методы с одинаковым <see cref="Channel"/> упорядочиваются относительно друг друга;
    /// разные каналы независимы (потеря/задержка в одном не блокирует другие). Канал по
    /// умолчанию — 0 (тот же, что у глобального режима <see cref="Client.OrderedGuaranteed"/>).
    /// </para>
    /// <para>
    /// Очерёдность применяется ТОЛЬКО к guaranteed-доставке. На методе, чей <see cref="RCType"/>
    /// не гарантирует доставку (<see cref="RCType.Fast"/>/<see cref="RCType.FastForwarding"/>),
    /// атрибут не действует. Соответствует <see cref="Client.SetOrderedChannel(long, byte)"/>.
    /// </para>
    /// </remarks>
    [AttributeUsage(AttributeTargets.Method)]
    public class OrderedAttribute : Attribute
    {
        /// <summary>Канал очерёдности (0..255). Методы одного канала упорядочены между собой.</summary>
        public byte Channel { get; }

        /// <summary>Включить очерёдность для метода на заданном канале.</summary>
        /// <param name="channel">номер канала (по умолчанию 0)</param>
        public OrderedAttribute(byte channel = 0)
        {
            Channel = channel;
        }
    }
}
