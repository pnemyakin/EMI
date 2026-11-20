using SmartPackager;

namespace EMI.RPCInternal
{
    using NGC;

    internal sealed class PackedResult : IRPCReturn
    {
        private readonly byte[] _bytes;
        internal PackedResult(byte[] bytes) { _bytes = bytes; }
        public int PackSize => _bytes.Length;
        public void PackUp(INGCArray array) => _bytes.CopyTo(array.Bytes, array.Offset);
    }

    internal struct RPCReturn<T> : IRPCReturn
    {
        private static readonly Packager.M<T> Pack = Packager.Create<T>();
        private T Data;
        public int PackSize { get; private set; }

        public static RPCReturn<T> Create()
        {
            RPCReturn<T> s = new RPCReturn<T>
            {
                Data = default,
                PackSize = 0
            };

            return s;
        }

        public void Set(T data)
        {
            Data = data;
            PackSize = (int)Pack.CalcNeedSize(data);
        }

        public static IRPCReturn From(T value, bool snapshot = false)
        {
            if (snapshot) return new PackedResult(Pack.PackUP(value));
            var result = Create();
            result.Set(value);
            return result;
        }

        public void PackUp(INGCArray array)
        {
            Pack.PackUP(array.Bytes, array.Offset, Data);
        }
    }
}