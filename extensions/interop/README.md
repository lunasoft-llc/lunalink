# Interop checks for the extensions

These checks run the extensions against third-party software instead of the test doubles in the unit tests.

`host/` is a small program that starts a LunaLink master, the OPC UA facade (`LunaLink.OpcUa`), the MQTT bridge (`LunaLink.Bridge.Mqtt`) and one simulated LunaLink node (`boiler-1`, six tags of different types, a writable setpoint). It is configured with environment variables:

| Variable | Meaning |
|---|---|
| `LL_PORT` | LunaLink master port (default 7795) |
| `OPCUA_PORT` | Start the OPC UA facade on this port (Security None, Basic256Sha256, user `operator` / `op-pass`) |
| `MQTT`, `MQTT_PORT` | Start the MQTT bridge against this broker |
| `MQTT_MODE` | `sparkplug` (default) or `json` |
| `SPB_HOST_ID` | Sparkplug primary host id to wait for |
| `RUN_SECONDS` | How long the host runs (default 600) |

The host exists for testing only. Its credentials and its auto-accepted client certificates are not a configuration to copy.

## OPC UA with asyncua

[asyncua](https://github.com/FreeOpcUa/opcua-asyncio) is an OPC UA client written independently of the OPC Foundation stack that the facade uses.

```shell
pip install asyncua
dotnet build host
OPCUA_PORT=48410 dotnet run --project host &
python opcua_check.py opc.tcp://localhost:48410/LunaLink
```

The script checks, once without security and once with Basic256Sha256 SignAndEncrypt, a client certificate and a user name:

- the endpoints offered;
- the address space: the `Online` flag, the data types (Double, Float, Int32, String, Boolean), the description, the `EngineeringUnits` and `EURange` properties, and `AnalogItemType`;
- reading values with their quality and source timestamp;
- a subscription that delivers changes in order;
- a write that reaches the node, a write that the node rejects, and a write to a read-only tag (`BadNotWritable`);
- a wrong password (`BadUserAccessDenied`).

## Sparkplug B with pysparkplug and Mosquitto

[pysparkplug](https://github.com/matteosox/pysparkplug) is a Sparkplug B implementation independent of the bridge, including its own protobuf code. The script acts as the host application.

```shell
pip install pysparkplug
docker run -d --rm -p 127.0.0.1:18830:1883 -v "$PWD/mosquitto.conf:/mosquitto/config/mosquitto.conf:ro" eclipse-mosquitto:2
dotnet build host
python sparkplug_check.py host host.log 18830
```

`mosquitto.conf` needs two lines: `listener 1883` and `allow_anonymous true`.

The script starts the host itself, so it sees the first NBIRTH. It checks:

- the NBIRTH: sequence number 0, `bdSeq`, `Node Control/Rebirth`, and the metric data types;
- that NDATA follows with sequence numbers incremented by 1 (modulo 256), and that there is only one NBIRTH while nothing changes;
- that a rebirth request produces a new NBIRTH with sequence number 0 and the same `bdSeq`;
- that an NCMD write reaches the node and comes back in NDATA, and that an NCMD to a read-only metric is not executed;
- that killing the host makes the broker publish the NDEATH will with the `bdSeq` of the NBIRTH.

## Results (2026-12-03)

| Check | Third-party software | Result |
|---|---|---|
| `opcua_check.py` | asyncua 2.1.0 (Python 3.11) | 36 of 36 passed |
| `sparkplug_check.py` | pysparkplug 0.6.1, Eclipse Mosquitto 2.1.4 | 20 of 20 passed |

The first Sparkplug run found a bug: the master also calls `OnNodeHelloAsync` at every heartbeat, and the bridge treated each call as a reconnect, which made it send a new NBIRTH at every heartbeat. This is fixed, and `Heartbeat_DoesNotTriggerARebirth` in the unit tests covers it.

These checks do not replace a test with UaExpert or Ignition MQTT Engine, which are the clients most users run.
