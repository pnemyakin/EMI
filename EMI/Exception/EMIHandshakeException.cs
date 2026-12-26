using EMI.Handshake;

namespace EMI.MyException
{
    /// <summary>
    /// Возникает когда EMI-handshake отклонён: несовпадение версии протокола библиотеки,
    /// версии игры, отсутствие требуемой возможности у пира или повреждённый handshake-пакет.
    /// Клиент получает ошибку через <see cref="Client.Connect"/>, сервер через <see cref="Server.AdmissionFailed"/>.
    /// </summary>
    public class EMIHandshakeException : System.Exception
    {
        /// <summary>
        /// Машиночитаемая причина отказа.
        /// </summary>
        public HandshakeRejectReason Reason { get; }

        /// <summary>
        /// Версия протокола EMI пира (если была получена; иначе 0).
        /// </summary>
        public byte PeerProtocolVersion { get; }

        /// <summary>
        /// Возникает когда EMI-handshake отклонён.
        /// </summary>
        /// <param name="reason">машиночитаемая причина</param>
        /// <param name="message">человекочитаемое описание</param>
        /// <param name="peerProtocolVersion">версия протокола пира (0 если неизвестна)</param>
        public EMIHandshakeException(HandshakeRejectReason reason, string message, byte peerProtocolVersion = 0)
            : base(message)
        {
            Reason = reason;
            PeerProtocolVersion = peerProtocolVersion;
        }
    }
}
