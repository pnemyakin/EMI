namespace EMI.Handshake
{
    /// <summary>
    /// Правило проверки версии ИГРЫ (приходит извне от приложения), отдельное от
    /// версии библиотеки. В отличие от протокольной версии — настраиваемое и отключаемое.
    /// </summary>
    public enum GameVersionPolicy : byte
    {
        /// <summary>
        /// Проверка версии игры выключена целиком. Версия не проверяется и может
        /// не задаваться. Пир с любой (или пустой) версией принимается.
        /// </summary>
        Disabled = 0,
        /// <summary>
        /// Побайтовое равенство версий (значение по умолчанию, если версия задана).
        /// Несовпадение → отказ с <see cref="HandshakeRejectReason.GameVersionRejected"/>.
        /// </summary>
        Exact = 1,
        /// <summary>
        /// Решение принимает пользовательский делегат <see cref="GameVersionValidator"/>.
        /// Позволяет semver-диапазоны, «minor можно, major нельзя» и т.п.
        /// </summary>
        Custom = 2,
    }

    /// <summary>
    /// Пользовательский решатель совместимости версий игры (для <see cref="GameVersionPolicy.Custom"/>).
    /// Исполняется в потоке handshake ДО старта RPC — должен быть быстрым и не бросать.
    /// </summary>
    /// <param name="localVersion">версия игры этой стороны (может быть null/пустой)</param>
    /// <param name="remoteVersion">версия игры, присланная пиром (может быть null/пустой)</param>
    /// <param name="rejectReason">при возврате false — человекочитаемая причина отказа</param>
    /// <returns>true — версии совместимы; false — отказать в подключении</returns>
    public delegate bool GameVersionValidator(string localVersion, string remoteVersion, out string rejectReason);
}
