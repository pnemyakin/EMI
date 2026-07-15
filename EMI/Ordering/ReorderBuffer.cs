using System;
using System.Collections.Generic;

namespace EMI.Ordering
{
    /// <summary>
    /// Буфер переупорядочивания одного канала упорядоченных RPC (RPC_Ordered).
    /// Отдаёт пакеты строго по возрастанию seq (wrap-арифметика RFC 1982), удерживая
    /// пришедшие «вперёд» до заполнения пропуска. Сериализует СТАРТ обработчиков
    /// (порядок завершения async не гарантируется). Дубли/устаревшее — отбрасываются;
    /// выход за окно (слишком долгое ожидание пропущенного) → разрыв соединения с причиной.
    /// <para>Владение <see cref="InputStackBuffer.Handle"/> всегда переходит буферу:
    /// он либо диспетчеризует (владение уходит дальше), либо копит, либо освобождает.</para>
    /// </summary>
    internal sealed class ReorderBuffer
    {
        /// <summary>
        /// Предел окна: максимальный отрыв seq вперёд, который держим. Одновременно это и лимит
        /// памяти буфера, и порог «ждём пропущенный пакет слишком долго». Должен быть значительно
        /// меньше половины пространства short (32768), чтобы wrap-сравнение оставалось однозначным.
        /// </summary>
        public const int WindowLimit = 8192;

        private readonly byte _channel;
        private readonly Action<InputStackBuffer.Handle> _release; // диспетчеризует (DispatchRPCRun)
        private readonly Action<string> _disconnect;               // разрыв с причиной

        private readonly Dictionary<short, InputStackBuffer.Handle> _pending = new();
        private readonly object _lock = new();
        // Протокольный инвариант: отправитель начинает seq каждого канала с 0
        // (см. Client.NextOrderedSeq). Поэтому первый ожидаемый seq всегда 0 —
        // угадывать по первому пришедшему пакету НЕЛЬЗЯ: из-за Task.Run-на-пакет
        // (Client.RunProcessAccept) вызовы Accept идут в произвольном порядке, и
        // «первый увиденный» может не быть наименьшим.
        private short _expected = 0;
        private bool _broken;

        public ReorderBuffer(byte channel, Action<InputStackBuffer.Handle> release, Action<string> disconnect)
        {
            _channel = channel;
            _release = release;
            _disconnect = disconnect;
        }

        /// <summary>
        /// Принимает упорядоченный пакет. Владение хендлом переходит буферу в любом случае.
        /// </summary>
        public void Accept(short seq, InputStackBuffer.Handle handle)
        {
            // Пост держим под локом: это гарантирует, что порядок вызовов _release строго
            // соответствует возрастанию seq глобально по каналу (без гонок между потоками приёма).
            // По контракту IRpcDispatcher.Post не блокирует, поэтому удержание лока безопасно.
            lock (_lock)
            {
                if (_broken)
                {
                    handle.Dispose();
                    return;
                }

                int gap = (short)(seq - _expected);

                if (gap < 0)
                {
                    // Устаревшее/дубликат (уже прошли этот seq) — молча отбрасываем.
                    handle.Dispose();
                    return;
                }

                if (gap >= WindowLimit)
                {
                    // Уехали слишком далеко вперёд: пропущенного пакета нет слишком долго,
                    // либо seq стал неоднозначным. Дальше корректно упорядочить нельзя.
                    _broken = true;
                    handle.Dispose();
                    DropPending();
                    _disconnect($"ordered channel {_channel}: window exceeded (expected seq {_expected}, got {seq}) — missing packet or stall");
                    return;
                }

                if (gap > 0)
                {
                    // Пришло вперёд — придержим (перезапись дубля тем же seq не должна течь).
                    if (_pending.TryGetValue(seq, out var existing))
                        existing.Dispose();
                    _pending[seq] = handle;
                    return;
                }

                // gap == 0 — это ожидаемый пакет. Отдаём его и всю накопленную непрерывную цепочку.
                Release(handle);
                _expected = (short)(_expected + 1);

                while (_pending.TryGetValue(_expected, out var next))
                {
                    _pending.Remove(_expected);
                    Release(next);
                    _expected = (short)(_expected + 1);
                }
            }
        }

        private void Release(InputStackBuffer.Handle handle)
        {
            // _release владеет хендлом дальше (диспетчер освободит после Invoke).
            // Исключение здесь не должно оставлять буфер в залоченном/битом состоянии.
            _release(handle);
        }

        private void DropPending()
        {
            foreach (var kv in _pending)
                kv.Value.Dispose();
            _pending.Clear();
        }

        /// <summary>Освобождает все удерживаемые пакеты (при отключении/очистке).</summary>
        public void Clear()
        {
            lock (_lock)
            {
                _broken = true;
                DropPending();
            }
        }
    }
}
