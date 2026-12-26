using System;
using System.Collections.Generic;
using System.Diagnostics;

namespace EMI
{
    /// <summary>
    /// Что делать, когда очередь <see cref="PumpDispatcher"/> переполнена (<see cref="PumpDispatcher.MaxQueueDepth"/>).
    /// </summary>
    public enum PumpOverflowPolicy
    {
        /// <summary>Отклонить новый вызов. Для запросов EMI вернёт RpcBusy.</summary>
        DropNewest,
        /// <summary>Отбросить самый старый вызов в очереди, поставить новый.</summary>
        DropOldest,
        /// <summary>Игнорировать лимит и продолжать копить (риск роста памяти).</summary>
        Ignore,
    }

    /// <summary>
    /// Диспетчер для игровых движков (Unity и т.п.): складывает RPC-вызовы в потокобезопасную
    /// FIFO-очередь. Вызовы НЕ исполняются, пока вы не дёрнете <see cref="Pump()"/> из своего
    /// главного цикла (например, в <c>Update()</c>). Гарантирует последовательный порядок
    /// и исполнение в потоке, вызвавшем <see cref="Pump()"/>.
    /// </summary>
    /// <remarks>
    /// Пример (Unity):
    /// <code>
    /// var pump = new PumpDispatcher();
    /// var options = new NetworkOptions { Dispatcher = pump };
    /// // ...
    /// void Update() => pump.Pump();   // RPC-обработчики выполнятся здесь, в main-потоке
    /// </code>
    /// </remarks>
    public sealed class PumpDispatcher : IRpcDispatcher
    {
        private readonly record struct Entry(object Work, Action OnDrop, long DispatchId = 0)
        {
            internal void Run()
            {
                if (Work is Client client) _ = client.Run(DispatchId);
                else ((Action)Work)();
            }

            internal void Drop()
            {
                if (Work is Client client) client.DropInvocation(DispatchId);
                else OnDrop?.Invoke();
            }
        }

        private readonly Queue<Entry> _queue = new();

        /// <summary>Максимальная глубина очереди; при превышении срабатывает <see cref="OverflowPolicy"/>. 0 = без лимита.</summary>
        public int MaxQueueDepth { get; }

        /// <summary>Политика при переполнении очереди.</summary>
        public PumpOverflowPolicy OverflowPolicy { get; }

        /// <summary>Сколько вызовов ожидает в очереди прямо сейчас.</summary>
        public int PendingCount { get { lock (_queue) return _queue.Count; } }

        /// <summary>
        /// Вызывается, когда обработчик бросил исключение (по умолчанию EMI логирует сам,
        /// но здесь можно перехватить для своей телеметрии).
        /// </summary>
        public event Action<Exception> OnHandlerError;

        /// <summary>
        /// </summary>
        /// <param name="maxQueueDepth">лимит глубины очереди (0 = без лимита)</param>
        /// <param name="overflowPolicy">что делать при переполнении</param>
        public PumpDispatcher(int maxQueueDepth = 0, PumpOverflowPolicy overflowPolicy = PumpOverflowPolicy.DropNewest)
        {
            if (maxQueueDepth < 0) throw new ArgumentOutOfRangeException(nameof(maxQueueDepth));
            MaxQueueDepth = maxQueueDepth;
            OverflowPolicy = overflowPolicy;
        }

        /// <inheritdoc/>
        public void Post(Action call) => Enqueue(new(call, null));

        internal void Post(Action call, Action onDrop) => Enqueue(new(call, onDrop));

        void IRpcDispatcher.PostInvocation(RpcInvocation invocation) => Enqueue(new(invocation.Client, null, invocation.DispatchId));

        private void Enqueue(Entry item)
        {
            Entry dropped = default;
            lock (_queue)
            {
                if (MaxQueueDepth == 0 || _queue.Count < MaxQueueDepth || OverflowPolicy == PumpOverflowPolicy.Ignore)
                    _queue.Enqueue(item);
                else if (OverflowPolicy == PumpOverflowPolicy.DropOldest)
                {
                    dropped = _queue.Dequeue();
                    _queue.Enqueue(item);
                }
                else dropped = item;
            }
            dropped.Drop();
        }

        private bool TryTake(out Entry item)
        {
            lock (_queue) return _queue.TryDequeue(out item);
        }

        /// <summary>
        /// Исполнить все накопленные на текущий момент RPC-вызовы в потоке вызывающего.
        /// Обрабатывает только те вызовы, что уже были в очереди на момент вызова — новые,
        /// добавленные во время работы, достанутся следующему <see cref="Pump()"/> (нет риска зациклиться).
        /// </summary>
        /// <returns>сколько вызовов исполнено</returns>
        public int Pump()
        {
            int snapshot = PendingCount;
            int done = 0;
            while (done < snapshot && TryTake(out var call))
            {
                done++;
                try { call.Run(); }
                catch (Exception e) { OnHandlerError?.Invoke(e); }
            }
            return done;
        }

        /// <summary>
        /// Исполнить не более <paramref name="max"/> вызовов за один заход (ограничение бюджета кадра).
        /// </summary>
        /// <param name="max">максимум вызовов; значения &lt;= 0 ничего не делают</param>
        /// <returns>сколько вызовов исполнено</returns>
        public int Pump(int max)
        {
            int done = 0;
            while (done < max && TryTake(out var call))
            {
                done++;
                try { call.Run(); }
                catch (Exception e) { OnHandlerError?.Invoke(e); }
            }
            return done;
        }

        /// <summary>
        /// Исполнять вызовы, пока не истечёт <paramref name="budget"/> (ограничение времени на кадр).
        /// <para>
        /// Бюджет проверяется МЕЖДУ вызовами и не прерывает уже запущенный обработчик —
        /// один тяжёлый вызов может выйти за бюджет (кооперативная модель, мягкий потолок).
        /// Хотя бы один вызов исполняется всегда (если очередь непуста), даже при нулевом бюджете,
        /// чтобы очередь гарантированно двигалась.
        /// </para>
        /// </summary>
        /// <param name="budget">лимит времени на этот заход</param>
        /// <returns>сколько вызовов исполнено</returns>
        public int Pump(TimeSpan budget) => Pump(int.MaxValue, budget);

        /// <summary>
        /// Комбинированный бюджет: не более <paramref name="max"/> вызовов И не дольше <paramref name="budget"/>.
        /// Ограничение по времени проверяется между вызовами (см. <see cref="Pump(TimeSpan)"/>).
        /// </summary>
        /// <param name="max">максимум вызовов за заход</param>
        /// <param name="budget">лимит времени на этот заход</param>
        /// <returns>сколько вызовов исполнено</returns>
        public int Pump(int max, TimeSpan budget)
        {
            if (max <= 0) return 0;
            long budgetTicks = budget.Ticks > 0 ? budget.Ticks : 0;
            long start = Stopwatch.GetTimestamp();
            int done = 0;
            while (done < max && TryTake(out var call))
            {
                done++;
                try { call.Run(); }
                catch (Exception e) { OnHandlerError?.Invoke(e); }
                // Проверяем бюджет ПОСЛЕ исполнения — минимум один вызов гарантирован.
                if (Stopwatch.GetElapsedTime(start).Ticks >= budgetTicks) break;
            }
            return done;
        }

        /// <summary>Отбросить все ожидающие вызовы без исполнения (например, при смене сцены).</summary>
        public void Clear()
        {
            Entry[] discarded;
            lock (_queue)
            {
                discarded = _queue.ToArray();
                _queue.Clear();
            }
            foreach (var item in discarded) item.Drop();
        }
    }
}
