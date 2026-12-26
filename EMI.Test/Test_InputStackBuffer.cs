namespace EMI.Test;

[TestClass]
public sealed class Test_InputStackBuffer
{
    [TestMethod, Timeout(5000)]
    public async Task PoppedButRetainedBytesStillBlockTheProducer()
    {
        var buffer = new InputStackBuffer(5, 15);
        await buffer.Push(new FakeArray(6), default);
        await buffer.Push(new FakeArray(15), default);
        using var held = await buffer.Pop(default);
        using var stop = new CancellationTokenSource();
        var blocked = buffer.Push(new FakeArray(100), stop.Token);
        Assert.IsFalse(blocked.IsCompleted);
        stop.Cancel();
        await blocked;
        Assert.AreEqual(1, buffer.Count);
        Assert.AreEqual(21, buffer.OccupiedCapacity);
        held.Dispose();
        using var second = await buffer.Pop(default);
        second.Dispose();
        Assert.AreEqual(0, buffer.OccupiedCapacity);
    }

    [TestMethod, Timeout(5000)]
    public async Task ReleasingTheHandleUnblocksTheProducer()
    {
        var buffer = new InputStackBuffer(5, 15);
        await buffer.Push(new FakeArray(12), default);
        await buffer.Push(new FakeArray(6), default);
        using var handle = await buffer.Pop(default);
        var next = buffer.Push(new FakeArray(100), default);
        Assert.IsFalse(next.IsCompleted);
        handle.Dispose();
        await next;
        Assert.AreEqual(2, buffer.Count);
        using var second = await buffer.Pop(default);
        using var third = await buffer.Pop(default);
        Assert.AreEqual(100, third.Buffer.Length);
    }

    [TestMethod, Timeout(5000)]
    public async Task ReaderWaitsForAnItem()
    {
        var buffer = new InputStackBuffer(5, 15);
        var task = buffer.Pop(default);
        Assert.IsFalse(task.IsCompleted);
        await buffer.Push(new FakeArray(6), default);
        using var handle = await task;
        Assert.AreEqual(6, handle.Buffer.Length);
    }

    [TestMethod, Timeout(5000)]
    public async Task FullQueueWaitsForAnAvailableSlot()
    {
        var buffer = new InputStackBuffer(2, 15);
        await buffer.Push(new FakeArray(1), default);
        await buffer.Push(new FakeArray(1), default);
        var waiting = buffer.Push(new FakeArray(1), default);
        Assert.IsFalse(waiting.IsCompleted);
        using var first = await buffer.Pop(default);
        await waiting;
        Assert.AreEqual(2, buffer.Count);
        using var second = await buffer.Pop(default);
        using var third = await buffer.Pop(default);
    }
}
