using System;

namespace EMI.DebugLog
{
    using Headless;
    /// <summary>
    /// Для вывода отладочной информации
    /// </summary>
    public class Logger
    {
        /// <summary>
        /// Вызывается когда EMI логирует сообщение
        /// </summary>
        /// <param name="client">клиент который вызвал сообщение или null если сервер</param>
        /// <param name="type">тип сообщения</param>
        /// <param name="time">время когда было сгенерировано сообщение</param>
        /// <param name="message">текст сообщения</param>
        public delegate void Message(Client client, LogType type, DateTime time, string message);
        /// <summary>
        /// Вызывается при создании сообщения
        /// </summary>
        public event Message OnMessage;
        internal Logger()
        {

        }

        internal void Log(LogMessage message, params object[] format)
        {
#if !DEBUG
            if (OnMessage == null) return;
#endif
            string msg = message.ArgCount > 0 ? message.Format(format) : message.Message;
#if DEBUG
            Console.WriteLine(string.Concat("EMI => ", message.Type.ToString(), " => ", msg));
#endif
            OnMessage?.Invoke(null, message.Type, DateTime.Now, msg);
        }

        internal void Log(Client client, LogMessage message, params object[] format)
        {
#if !DEBUG
            if (OnMessage == null) return;
#endif
            string msg = message.ArgCount > 0 ? message.Format(format) : message.Message;
#if DEBUG
            Console.WriteLine(string.Concat("EMI => ", message.Type.ToString(), " => client: ", client.RemoteAddress, " => ", msg));
#endif
            OnMessage?.Invoke(client, message.Type, DateTime.Now, msg);
        }


        internal void Log(HeadlessHandler client, LogMessage message, params object[] format)
        {
#if !DEBUG
            if (OnMessage == null) return;
#endif
            string msg = message.ArgCount > 0 ? message.Format(format) : message.Message;
#if DEBUG
            Console.WriteLine(string.Concat("EMI => ", message.Type.ToString(), " => client: ", client.ToString(), " => ", msg));
#endif
            OnMessage?.Invoke(null, message.Type, DateTime.Now, msg);
        }

        /// <summary>
        /// Логирует предупреждение (публичный метод для использования из SyncInterface)
        /// </summary>
        public void LogWarning(string message)
        {
#if DEBUG
            Console.WriteLine(string.Concat("EMI => Warning => ", message));
#endif
            OnMessage?.Invoke(null, LogType.Warning, DateTime.Now, message);
        }
    }
}
