using EMI.NGC;

namespace EMI.NetStream;

public static class FileDownloader
{
    public readonly record struct DownloadProgress(long TotalLength, long DownloadedLength)
    {
        public double Percent => TotalLength > 0 ? 100.0 * DownloadedLength / TotalLength : 100;
    }

    private static async Task ReleaseLateOpen(Client client, Task<long> request)
    {
        try
        {
            long address = await request.ConfigureAwait(false);
            if (address > 0 && client.IsConnect)
                await IRemoteStreamRpc.Remote(client, new(address)).Close().ConfigureAwait(false);
        }
        catch { /* The host expires unclaimed opens and cleans up on disconnect. */ }
    }

    /// <summary>At most four positional reads in flight. Writes to the destination stay ordered.</summary>
    public static async Task<bool> Download(Client client, RpcAddress hostAddress, string fileName, Stream destination,
        Action<DownloadProgress>? progress = null, int chunkSize = StreamContracts.MaxBlock,
        CancellationToken cancellationToken = default, int window = 2)
    {
        ArgumentNullException.ThrowIfNull(fileName);
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(chunkSize);
        if (window is < 1 or > 4) throw new ArgumentOutOfRangeException(nameof(window));
        if (!destination.CanWrite) throw new ArgumentException("Expected writable destination", nameof(destination));
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        // Keep the address reply alive even if the caller stops waiting. A remote
        // open might already have succeeded and needs a matching close.
        ArgumentOutOfRangeException.ThrowIfNegative(hostAddress.Value);
        var request = IFileSourceRpc.Remote(client, hostAddress).OpenFile(fileName);
        long address;
        try { address = await request.WaitAsync(cancellationToken).ConfigureAwait(false); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _ = ReleaseLateOpen(client, request);
            throw;
        }
        if (address < 0) return false;
        NetStreamRemote opened;
        try { opened = await NetStreamRemote.Open(client, address, cancellationToken).ConfigureAwait(false); }
        catch
        {
            if (address > 0 && client.IsConnect)
                try { await IRemoteStreamRpc.Remote(client, new(address)).Close().ConfigureAwait(false); }
                catch { /* Preserve the original open error. */ }
            throw;
        }
        await using var remote = opened;
        if (!remote.CanSeek || !remote.CanRead) throw new NotSupportedException("Files must be seekable and readable");
        chunkSize = Math.Min(chunkSize, StreamContracts.ReadLimit(client.Settings.ReceiveLimit));
        long next = 0, written = 0, total = remote.Length;
        var pending = new Queue<(int Count, Task<RawBuffer> Transfer)>();
        try
        {
            while (written < total)
            {
                while (next < total && pending.Count < window)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    // Return progress early without leaving the link idle. The next positional
                    // read may already fill the negotiated window while this prefix is in flight.
                    int block = next == 0 && window > 1 && total > chunkSize ? Math.Min(chunkSize, 128 << 10) : chunkSize;
                    int count = (int)Math.Min(block, total - next);
                    pending.Enqueue((count, remote.ReadAt(next, count, stop.Token)));
                    next += count;
                }
                var head = pending.Dequeue();
                using var data = await head.Transfer.ConfigureAwait(false);
                if (data.Length != head.Count) throw new EndOfStreamException("Remote file changed during download");
                await destination.WriteAsync(data.Memory, cancellationToken).ConfigureAwait(false);
                written += data.Length;
                progress?.Invoke(new(total, written));
            }
            return true;
        }
        finally
        {
            await stop.CancelAsync().ConfigureAwait(false);
            while (pending.TryDequeue(out var pendingRead))
            {
                try { (await pendingRead.Transfer.ConfigureAwait(false)).Dispose(); }
                catch { /* An earlier failure or cancellation is already being propagated. */ }
            }
        }
    }
}
