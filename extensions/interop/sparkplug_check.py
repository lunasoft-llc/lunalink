"""Acts as a Sparkplug B host application with pysparkplug (an implementation independent of the bridge) and checks
the LunaLink MQTT bridge: NBIRTH contents, seq and bdSeq rules, NDATA, rebirth, NCMD writes and NDEATH."""
import os
import subprocess
import sys
import threading
import time

import pysparkplug as spb

# usage: python sparkplug_check.py <host project dir> <host log file> [broker port]
HOST = os.path.abspath(sys.argv[1])
HOST_LOG = sys.argv[2]
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 1883
GROUP = "Interop"
NODE = "boiler-1"
lock = threading.Lock()
msgs = []
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail else ""), flush=True)


def on_msg(client, message):
    with lock:
        msgs.append((time.time(), message))


def wait_for(pred, timeout):
    end = time.time() + timeout
    while time.time() < end:
        with lock:
            for t, m in msgs:
                if pred(m):
                    return m
        time.sleep(0.1)
    return None


client = spb.Client(client_id="spb-interop-host")
client.connect("127.0.0.1", port=PORT, blocking=False)
time.sleep(1)
client.subscribe(spb.Topic(group_id=GROUP, message_type=spb.MULTI_LEVEL_WILDCARD), spb.QoS.AT_LEAST_ONCE, on_msg)
time.sleep(0.5)

# Start the LunaLink side now, so the very first NBIRTH is observed.
proc = subprocess.Popen(["dotnet", "run", "--no-build", "--project", HOST], cwd=HOST, stdout=open(HOST_LOG, "w"), stderr=subprocess.STDOUT,
                        env={**os.environ, "MQTT": "127.0.0.1", "MQTT_PORT": str(PORT), "LL_PORT": "7796", "RUN_SECONDS": "60"})

def is_type(m, t):
    return m.topic.message_type == t and m.topic.edge_node_id == NODE


birth = wait_for(lambda m: is_type(m, spb.MessageType.NBIRTH) and len(m.payload.metrics) > 3, 45)
check("NBIRTH received", birth is not None)
if birth is None:
    proc.kill()
    sys.exit(1)
p = birth.payload
names = {m.name: m for m in p.metrics}
check("NBIRTH seq is 0", p.seq == 0, str(p.seq))
check("NBIRTH has bdSeq", "bdSeq" in names, str(names.get("bdSeq")))
bdseq = names["bdSeq"].value
check("NBIRTH has Node Control/Rebirth (Boolean)", "Node Control/Rebirth" in names and names["Node Control/Rebirth"].datatype == spb.DataType.BOOLEAN)
expected = {"Plant/Boiler/Temperature": spb.DataType.DOUBLE, "Plant/Boiler/Pressure": spb.DataType.FLOAT,
            "Plant/Boiler/Setpoint": spb.DataType.DOUBLE, "Plant/Boiler/Counter": spb.DataType.INT32,
            "Plant/Boiler/State": spb.DataType.STRING, "Plant/Boiler/Running": spb.DataType.BOOLEAN}
for n, dt in expected.items():
    m = names.get(n)
    check(f"NBIRTH metric {n} {dt.name}", m is not None and m.datatype == dt, f"{m.datatype.name if m else None} alias={m.alias if m else None}")
by_alias = {}

# NDATA: decoded against the birth, seq continues modulo 256
t0 = time.time()
time.sleep(4)
with lock:
    stream = [m for t, m in msgs if m.topic.edge_node_id == NODE and m.topic.message_type in (spb.MessageType.NBIRTH, spb.MessageType.NDATA)]
ndata = [m for m in stream if m.topic.message_type == spb.MessageType.NDATA]
check("NDATA flowing", len(ndata) >= 3, f"{len(ndata)} messages")
seqs = [m.payload.seq for m in stream]
ok_seq = all((b - a) % 256 == 1 for a, b in zip(seqs, seqs[1:]))
births = sum(1 for m in stream if m.topic.message_type == spb.MessageType.NBIRTH)
check("seq: NBIRTH 0, then +1 per NDATA (mod 256)", ok_seq and seqs[0] == 0, str(seqs[:12]))
check("exactly one NBIRTH while nothing changes (no heartbeat rebirths)", births == 1, f"{births} NBIRTH")
known = all((mm.alias in by_alias) or (mm.name in names) for m in ndata for mm in m.payload.metrics)
check("NDATA metrics refer to birth aliases or names", known)

# Rebirth on request
client.publish(spb.Message(spb.Topic(group_id=GROUP, message_type=spb.MessageType.NCMD, edge_node_id=NODE),
                           spb.NCmd(spb.get_current_timestamp(), (spb.Metric(spb.get_current_timestamp(), "Node Control/Rebirth", spb.DataType.BOOLEAN, value=True),)),
                           spb.QoS.AT_MOST_ONCE, False))
t1 = time.time()
rebirth = wait_for(lambda m: is_type(m, spb.MessageType.NBIRTH) and m.payload.timestamp / 1000 > t1 - 1 and m is not birth, 10)
check("Rebirth on Node Control/Rebirth", rebirth is not None)
if rebirth:
    rn = {m.name: m for m in rebirth.payload.metrics}
    check("Rebirth seq 0, same bdSeq", rebirth.payload.seq == 0 and rn["bdSeq"].value == bdseq, f"seq={rebirth.payload.seq} bdSeq={rn['bdSeq'].value}")

# NCMD write by alias
sp = names["Plant/Boiler/Setpoint"]
client.publish(spb.Message(spb.Topic(group_id=GROUP, message_type=spb.MessageType.NCMD, edge_node_id=NODE),
                           spb.NCmd(spb.get_current_timestamp(), (spb.Metric(spb.get_current_timestamp(), sp.name, spb.DataType.DOUBLE, value=73.25),)),
                           spb.QoS.AT_MOST_ONCE, False))
t2 = time.time()
echo = wait_for(lambda m: is_type(m, spb.MessageType.NDATA) and any(mm.name == sp.name and mm.value == 73.25 for mm in m.payload.metrics), 10)
check("NCMD write reaches node and is reported back", echo is not None and "NODE-WRITE Setpoint=73.25" in open(HOST_LOG).read())

# NCMD to a read-only metric must not reach the node
tm = names["Plant/Boiler/Temperature"]
client.publish(spb.Message(spb.Topic(group_id=GROUP, message_type=spb.MessageType.NCMD, edge_node_id=NODE),
                           spb.NCmd(spb.get_current_timestamp(), (spb.Metric(spb.get_current_timestamp(), tm.name, spb.DataType.DOUBLE, value=1.0),)),
                           spb.QoS.AT_MOST_ONCE, False))
time.sleep(3)
check("NCMD to read-only metric not executed", "NODE-WRITE Temperature" not in open(HOST_LOG).read())

# Hard kill: the broker publishes the will (NDEATH) with the bdSeq of the NBIRTH
t3 = time.time()
if os.name == "nt":
    subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True)
else:
    proc.kill()
death = wait_for(lambda m: is_type(m, spb.MessageType.NDEATH), 90)
check("NDEATH after the bridge dies (will)", death is not None)
if death:
    got = death.payload.bd_seq_metric.value
    check("NDEATH bdSeq matches NBIRTH", got == bdseq, f"{got} vs {bdseq}")

client.disconnect()
print(f"{sum(results)}/{len(results)} passed")
sys.exit(0 if all(results) else 1)
