# LunaLink

**LunaLink** is a lightweight, high-performance node-to-master communication and data synchronization library designed for SCADA, industrial IoT, and edge computing environments. It enables secure, reliable, and bandwidth-efficient data streaming between edge **Nodes** (Clients) and a central **Master** (Server).

---

## Key Features

- **High-Performance Communication**: Uses raw TCP sockets with low-overhead frame handling to ensure sub-millisecond network communication.
- **Robust Encryption (TLS 1.3)**: Secure communications with optional TLS 1.3 support, including client certificate validation (Mutual TLS).
- **Extremely Compact Payloads (MessagePack)**: Instead of heavy JSON or XML, LunaLink uses **MessagePack** for binary serialization, saving substantial network bandwidth.
- **Fast Compression (LZ4)**: Compresses all transmitted frames using the highly optimized **LZ4** algorithm (via `K4os.Compression.LZ4`) to further reduce bandwidth, making it ideal for cellular (3G/4G/5G) or satellite telemetry links.
- **Offline Edge Resilience (Outbox Pattern)**: Features a local SQLite-backed outbox. When a Node loses connection to the Master, tag deltas are automatically queued to a local SQLite database (`outbox.db`). Upon reconnection, the outbox batch-replays pending deltas in chronological order and clears the database automatically.
- **Hosted Services**: Integrates out-of-the-box as background services (`BackgroundService`) in modern .NET (`net10.0`).

---

## Behind the Scenes: DLL Dependencies Explained

When you build a project referencing LunaLink, you will find several DLLs in your output directory:
- **`LunaLink.dll`**: The core library containing the communication protocol, frame headers, state machines, and background services.
- **`K4os.Compression.LZ4.dll`**: Provides the ultra-fast LZ4 compression logic used to compress network payloads.
- **`MessagePack.dll`**: Handles the high-speed binary serialization of tag delta models.
- **`Microsoft.Data.Sqlite.dll` & `SQLitePCLRaw.*.dll`**: Used by the edge Node outbox to write/read offline payloads to a local SQLite database.
- **`Microsoft.Extensions.*`**: Provide standards-based logging, hosting abstractions, and dependency injection framework.

---

## Configuration Settings (`appsettings.json`)

Configure LunaLink settings under the `"LunaLink"` configuration section:

```json
{
  "LunaLink": {
    "Port": 7777,
    "UseTls": false,
    "AuthToken": "your-super-secret-token",
    
    // Licensing settings (Node/Client Mode)
    "LicenseKey": "LUNA-XXXX-XXXX-XXXX-XXXX", // From lunasoft.az

    // Server-only settings (Master Mode)
    "CertificatePath": "certs/server.pfx",
    "CertificatePassword": "secret_password",
    "ClientCertificateRequired": false,

    // Client-only settings (Node Mode)
    "MasterHost": "127.0.0.1",
    "NodeId": "50e41793-181a-45c1-90a6-10499fa69b3f",
    "NodeName": "Edge-Node-01",
    "ReconnectDelaySeconds": 5,
    "ValidateServerCertificate": true,
    "ClientCertificatePath": "certs/client.pfx",
    "ClientCertificatePassword": "client_password"
  }
}
```

---

## Licensing & Hybrid Freemium Model

LunaLink runs on a hybrid licensing model:
- **Freemium Mode (Default)**: Enabled when `LicenseKey` is empty, invalid, or expired.
  - **Tag Limits**: Limited to a maximum of **50 unique tag IDs** per client lifetime. Additional tags are ignored.
  - **Offline Buffering**: SQLite outbox buffering is **disabled** (deltas are dropped on disconnection instead of queued).
- **Licensed Mode**: Unlocked with a valid license key (Trial, Standard, Premium, Enterprise).
  - **Unlimited Tags**: Removes the 50 tag limit completely.
  - **Offline Resilience**: Enables the SQLite outbox pattern, queuing and replaying tag deltas upon reconnection.

### Getting a License Key
Registered users on the [lunasoft.az](https://lunasoft.az) website can easily obtain a **Free 14-day Trial Key** directly from their user dashboard. Log in, click "Lisenziya Satın Al" (Buy License), navigate to the "Pulsuz Sınaq Versiyası" (Free Trial) tab, select `lunalink`, and click "Sınaq Açarı Yarat".

### Offline Validation & Grace Period
The client validates the key with `lunasoft.az` periodically (every **12 hours**) and caches the state. If the licensing server is unreachable due to internet connection issues, the library allows a **7-day grace period** using the last validated state before falling back to Freemium mode.

---

## Getting Started

### 1. Central Master (Server) Setup

#### Implement `ILunaLinkServerCallback`
This interface defines how the Server processes incoming node connections, handles new client registrations (Hello), and processes incoming tag updates:

```csharp
using LunaLink;

public class MyScadaServerCallback : ILunaLinkServerCallback
{
    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct)
    {
        Console.WriteLine($"Node '{nodeName}' ({nodeId}) registered from {remoteEndpoint}");
        return Task.CompletedTask;
    }

    public Task ProcessDataPointAsync(Guid tagId, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)
    {
        Console.WriteLine($"Received tag {tagId} update: Value={value}, Quality={quality}, Timestamp={timestamp}");
        return Task.CompletedTask;
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct)
    {
        // Return current cache/DB state of requested tags for node synchronization
        return Task.FromResult(new List<LunaLinkTagSnapshot>());
    }
}
```

#### Register Server Services
In your Master's `Program.cs`, bind settings and add the services:

```csharp
using LunaLink;

var builder = Host.CreateApplicationBuilder(args);

// Bind Configuration
builder.Services.Configure<LunaLinkOptions>(builder.Configuration.GetSection(LunaLinkOptions.Section));

// Register Server Dependencies
builder.Services.AddSingleton<LunaLinkNodeTracker>();
builder.Services.AddSingleton<ILunaLinkServerCallback, MyScadaServerCallback>();
builder.Services.AddHostedService<LunaLinkServer>();

var host = builder.Build();
host.Run();
```

---

### 2. Edge Node (Client) Setup

#### Implement `ILunaLinkClientCallback`
This interface dictates how the Node handles master-initiated requests such as tag write commands or retrieving the current data point snapshot:

```csharp
using LunaLink;

public class MyNodeClientCallback : ILunaLinkClientCallback
{
    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct)
    {
        // Provide current values of tag inputs requested by master
        return Task.FromResult(new List<LunaLinkTagSnapshot>());
    }

    public Task ProcessDataPointAsync(Guid tagId, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)
    {
        Console.WriteLine($"Data point received from Master: Tag={tagId}, Value={value}");
        return Task.CompletedTask;
    }

    public Task<bool> WriteTagAsync(Guid tagId, object? value, CancellationToken ct)
    {
        // Master commanded a tag write (e.g., Modbus register write/PLC output write)
        Console.WriteLine($"Command to write Tag {tagId} to value {value}");
        return Task.FromResult(true); // Return true if successful
    }

    public Task<int> GetConnectedDeviceCountAsync(CancellationToken ct)
    {
        return Task.FromResult(1); // Return count of connected local field devices
    }
}
```

#### Register Client Services
In your Node's `Program.cs`, configure options and add the services:

```csharp
using LunaLink;

var builder = Host.CreateApplicationBuilder(args);

// Bind Configuration
builder.Services.Configure<LunaLinkOptions>(builder.Configuration.GetSection(LunaLinkOptions.Section));

// Register Client Dependencies
builder.Services.AddSingleton<LunaLinkOutbox>();
builder.Services.AddSingleton<ILunaLinkClientCallback, MyNodeClientCallback>();

// Register Client background worker and cast it to ILunaLinkClient
builder.Services.AddSingleton<LunaLinkClient>();
builder.Services.AddHostedService<LunaLinkClient>(sp => sp.GetRequiredService<LunaLinkClient>());
builder.Services.AddSingleton<ILunaLinkClient>(sp => sp.GetRequiredService<LunaLinkClient>());

var host = builder.Build();

// Ensure the SQLite outbox database is initialized before starting
var outbox = host.Services.GetRequiredService<LunaLinkOutbox>();
await outbox.InitializeAsync();

host.Run();
```

#### Streaming Tag Deltas from Client
To send tag updates from your Node program, resolve the `ILunaLinkClient` interface and invoke `SendTagDeltaAsync`:

```csharp
using LunaLink;

public class TagReaderService
{
    private readonly ILunaLinkClient _lunaLinkClient;

    public TagReaderService(ILunaLinkClient lunaLinkClient)
    {
        _lunaLinkClient = lunaLinkClient;
    }

    public async Task ReadAndSendDeltasAsync()
    {
        var deltas = new List<(Guid tagId, object? value, LunaLinkQuality quality, DateTimeOffset timestamp, LunaLinkDataType dataType)>
        {
            (
                Guid.Parse("d3b07384-d113-4c91-a1d2-c516de0d1234"),
                24.5f,
                LunaLinkQuality.Good,
                DateTimeOffset.UtcNow,
                LunaLinkDataType.Float
            )
        };

        // If client is offline, this will automatically store deltas in the SQLite Outbox
        // and replay them sequentially once connection to Master is restored.
        await _lunaLinkClient.SendTagDeltaAsync(deltas);
    }
}
```
