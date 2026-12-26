using EMI;
using EMI.NetTCP;
using EMI.NetStream;

var config = new NetworkConfigurationBuilder().AddModule(StreamContracts.Instance).Build();
await using var server = new Server(NetTCPService.Service, config);
server.Start("127.0.0.1#25566");
await using var client = new Client(NetTCPService.Service, config);
if (!await client.Connect("127.0.0.1#25566")) throw new IOException();
var peer = await server.Accept();
using var files = new FilesHost(peer, 0, name => name == "demo" ? new MemoryStream("example"u8.ToArray()) : null);
using var target = new MemoryStream();
if (!await FileDownloader.Download(client, files.Address, "demo", target) ||
    !target.ToArray().AsSpan().SequenceEqual("example"u8)) throw new InvalidDataException();
Console.WriteLine("File verified.");
