using System.Buffers;
using System.Diagnostics;
using EMI;
using EMI.Generated;
using EMI.Network;
using EMI.NGC;

[RpcContract]
public interface IInput
{
    void Copy(byte[] data);
    void Own(OwnedBlock data);
    void Borrow(scoped RpcBytes data);
}

// Only the probe sees the incoming transport array. User handlers get the ordinary public contract.
internal static class Ownership
{
    private sealed class Tap(INetworkService service) : INetworkService
    {
        internal Client? Receiver;
        internal byte[]? Last;
        internal long Peak;
        internal int Returns;
        public INetworkClient GetNewClient() => new Socket(service.GetNewClient(), this);
        public INetworkServer GetNewServer() => service.GetNewServer();

        private sealed class Packet(INGCArray inner, Tap tap) : INGCArray
        {
            public byte[] Bytes => inner.Bytes;
            public int Length => inner.Length;
            public int Offset { get => inner.Offset; set => inner.Offset = value; }
            public void Dispose()
            {
                inner.Dispose();
                Interlocked.Increment(ref tap.Returns);
            }
        }

        private sealed class Socket(INetworkClient inner, Tap tap) : INetworkClient, ITransportFeatures, IReceiveSizeLimit
        {
            public int MaxPacketSize
            {
                get => ((IReceiveSizeLimit)inner).MaxPacketSize;
                set => ((IReceiveSizeLimit)inner).MaxPacketSize = value;
            }
            public void UseBufferBudget(BufferBudget budget) => ((ITransportFeatures)inner).UseBufferBudget(budget);
            public bool IsConnect => inner.IsConnect;
            public int SendByteSpeed => inner.SendByteSpeed;
            public float DeliveredRate => inner.DeliveredRate;
            public RandomDropType RandomDrop { get => inner.RandomDrop; set => inner.RandomDrop = value; }
            public event INetworkClientDisconnected Disconnected
            {
                add => inner.Disconnected += value;
                remove => inner.Disconnected -= value;
            }
            public Task<bool> Connect(string address, CancellationToken token) => inner.Connect(address, token);
            public void Disconnect(string reason) => inner.Disconnect(reason);
            public string GetRemoteClientAddress() => inner.GetRemoteClientAddress();
            public Task Send(INGCArray array, bool reliable, CancellationToken token) => inner.Send(array, reliable, token);
            public async Task<INGCArray> AcceptPacket(int size, CancellationToken token)
            {
                var frame = await inner.AcceptPacket(size, token).ConfigureAwait(false);
                if (tap.Receiver is not { } receiver) return frame;
                tap.Last = frame.Bytes;
                tap.Peak = Math.Max(tap.Peak, receiver.BufferedBytes);
                return new Packet(frame, tap);
            }
        }
    }

    private sealed class Inputs(Tap tap, byte[] pattern) : IInput
    {
        internal TaskCompletionSource Done = null!;
        internal readonly List<OwnedBlock> Blocks = [];
        internal readonly List<byte[]> Arrays = [];
        internal long Copied;
        internal int Offset;
        internal bool ReleaseNow;

        public void Copy(byte[] data)
        {
            Arrays.Add(data);
            Check(data, false);
        }

        public void Own(OwnedBlock data)
        {
            if (ReleaseNow)
            {
                using (data) Check(data.Span, true);
            }
            else
            {
                Blocks.Add(data);
                Check(data.Span, true);
            }
        }

        public void Borrow(scoped RpcBytes data) => Check(data.Span, true);

        private void Check(ReadOnlySpan<byte> data, bool expectSlice)
        {
            ReadOnlySpan<byte> input = tap.Last;
            bool overlaps = input.Overlaps(data, out int offset);
            if (!overlaps) Copied += data.Length;
            Offset = offset;
            if (overlaps != expectSlice || overlaps && offset <= 0 || !data.SequenceEqual(pattern))
                Done.TrySetException(new InvalidDataException("Unexpected input copy, offset or payload"));
            else Done.TrySetResult();
        }
    }

    internal static async Task Run(int bytes, int calls)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = limit.Token;
        using var local = new LocalTransport();
        var tap = new Tap(local.Service);
        var config = new NetworkConfigurationBuilder().AddModule(TransferBenchContracts.Instance).Build();
        var options = new NetworkOptions { PingMode = PingMode.Off };
        await using var server = new Server(local.Service, config, options);
        server.Start("host");
        await using var client = new Client(tap, config, options);
        await client.Connect("user", token);
        var peer = await server.Accept(token);
        tap.Receiver = client;
        var array = new byte[bytes];
        new Random(11).NextBytes(array);
        // The sender's rented memory is read-only once handed to the wrapper.
        var rent = MemoryPool<byte>.Shared.Rent(bytes);
        array.AsMemory().CopyTo(rent.Memory);
        using var block = new OwnedBlock(rent, bytes);
        var input = new Inputs(tap, array);
        using var binding = IInputRpc.Bind(client, input);
        var proxy = IInputRpc.Remote(peer);
        foreach (var kind in new[] { "copy", "released", "owned", "borrowed" })
        {
            for (int pass = 0; pass < 2; ++pass)
            {
                int count = pass == 0 ? Math.Min(calls, 16) : calls;
                input.ReleaseNow = kind == "released";
                tap.Peak = input.Copied = tap.Returns = 0;
                long allocated = GC.GetTotalAllocatedBytes(true);
                long started = Stopwatch.GetTimestamp();
                for (int i = 0; i < count; ++i)
                {
                    input.Done = new(TaskCreationOptions.RunContinuationsAsynchronously);
                    switch (kind)
                    {
                        case "copy": proxy.Copy(array); break;
                        case "released": case "owned": proxy.Own(block); break;
                        case "borrowed": proxy.Borrow(new RpcBytes(array)); break;
                    }
                    await input.Done.Task.WaitAsync(token);
                }
                while (client.Load.Running != 0 || peer.Load.Sending != 0) await Task.Delay(1, token);
                long retained = client.BufferedBytes;
                foreach (var item in input.Blocks)
                {
                    if (!item.Span.SequenceEqual(array)) throw new InvalidDataException("Owned bytes changed");
                    item.Dispose();
                    item.Dispose();
                }
                foreach (var item in input.Arrays)
                    if (!item.AsSpan().SequenceEqual(array)) throw new InvalidDataException("Independent array changed");
                while (Volatile.Read(ref tap.Returns) < count) await Task.Delay(1, token);
                if (tap.Returns != count || client.BufferedBytes != 0) throw new InvalidDataException("Unbalanced lease");
                long allocation = GC.GetTotalAllocatedBytes(true) - allocated;
                if (pass == 1)
                    Console.WriteLine($"input={kind} calls={count} bytes={bytes} allocated={allocation} copiedBytes={input.Copied} offset={input.Offset} peakPool={tap.Peak} retainedPool={retained} retainedArray={(long)input.Arrays.Count * bytes} returns={tap.Returns} ms={Stopwatch.GetElapsedTime(started).TotalMilliseconds:F3}");
                input.Arrays.Clear();
                input.Blocks.Clear();
                tap.Last = null;
            }
        }
        tap.Receiver = null;
    }
}
