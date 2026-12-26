using System;
using System.Threading.Tasks;

namespace EMI
{
    /// <summary>
    /// Диспетчер по умолчанию: каждый RPC-вызов исполняется на пуле потоков.
    /// Максимальный параллелизм, порядок исполнения НЕ гарантируется.
    /// Поведение идентично тому, что EMI делал до появления сменяемых диспетчеров.
    /// </summary>
    public sealed class ThreadPoolDispatcher : IRpcDispatcher
    {
        /// <summary>Общий экземпляр без состояния — можно переиспользовать.</summary>
        public static readonly ThreadPoolDispatcher Instance = new ThreadPoolDispatcher();

        /// <inheritdoc/>
        public void Post(Action call) => Task.Run(call);

        void IRpcDispatcher.PostInvocation(RpcInvocation invocation) =>
            (invocation.Worker ??= new WorkItem()).Post(invocation.Posted);

        // A reusable work item avoids the runtime's per-dispatch callback wrapper.
        // Capture every post separately, including suppressed execution-context flow.
        internal sealed class WorkItem : IThreadPoolWorkItem
        {
            private PostedInvocation _posted;
            private ExecutionContext _context;

            internal void Post(PostedInvocation posted)
            {
                _posted = posted;
                _context = ExecutionContext.Capture();
                if (ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: true)) return;
                _context = null;
                posted.Dropped();
            }

            void IThreadPoolWorkItem.Execute()
            {
                var context = _context;
                _context = null;
                // Start may finish synchronously and return this slot to the queue.
                // No fields may be accessed after it returns.
                if (context == null) _posted.Start();
                else ExecutionContext.Run(context, static state => ((WorkItem)state)._posted.Start(), this);
            }
        }
    }
}
