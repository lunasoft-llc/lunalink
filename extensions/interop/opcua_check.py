"""Checks the LunaLink OPC UA facade with asyncua (FreeOpcUa), a client independent of the OPC Foundation stack."""
import asyncio
import os
import sys

from asyncua import Client, ua
from asyncua.crypto.security_policies import SecurityPolicyBasic256Sha256
from asyncua.crypto.cert_gen import setup_self_signed_certificate
from cryptography.x509.oid import ExtendedKeyUsageOID

# usage: python opcua_check.py opc.tcp://localhost:48410/LunaLink
URL = sys.argv[1]
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail else ""))


async def find(node, path):
    for part in path:
        children = await node.get_children()
        nxt = None
        for c in children:
            if (await c.read_browse_name()).Name == part:
                nxt = c
                break
        if nxt is None:
            raise KeyError(f"{part} not found under {await node.read_browse_name()}")
        node = nxt
    return node


class Handler:
    def __init__(self):
        self.values = []

    def datachange_notification(self, node, val, data):
        self.values.append(val)


async def run_session(client, label):
    root = client.nodes.objects
    boiler = await find(root, ["LunaLink", "boiler-1"])
    online = await find(boiler, ["Online"])
    check(f"{label}: Online flag", await online.read_value() is True)

    temp = await find(boiler, ["Plant", "Boiler", "Temperature"])
    dv = await temp.read_data_value()
    check(f"{label}: read Temperature", dv.StatusCode.is_good() and isinstance(dv.Value.Value, float),
          f"{dv.Value.Value} {dv.StatusCode.name} src={dv.SourceTimestamp}")
    check(f"{label}: source timestamp present", dv.SourceTimestamp is not None)
    check(f"{label}: DataType Double", (await temp.read_data_type()) == ua.NodeId(ua.ObjectIds.Double))
    desc = await temp.read_description()
    check(f"{label}: Description", desc.Text == "Boiler water temperature", desc.Text)
    props = {(await p.read_browse_name()).Name: p for p in await temp.get_properties()}
    eu = await props["EngineeringUnits"].read_value() if "EngineeringUnits" in props else None
    check(f"{label}: EngineeringUnits", eu is not None and eu.DisplayName.Text == "degC", str(eu.DisplayName.Text if eu else None))
    rng = await props["EURange"].read_value() if "EURange" in props else None
    check(f"{label}: EURange", rng is not None and rng.Low == 0 and rng.High == 120, f"{rng.Low if rng else None}..{rng.High if rng else None}")
    td = await temp.read_type_definition()
    check(f"{label}: AnalogItemType", td == ua.NodeId(ua.ObjectIds.AnalogItemType), str(td))

    for name, typ, py in [("Pressure", ua.ObjectIds.Float, float), ("Counter", ua.ObjectIds.Int32, int),
                          ("State", ua.ObjectIds.String, str), ("Running", ua.ObjectIds.Boolean, bool)]:
        n = await find(boiler, ["Plant", "Boiler", name])
        v = await n.read_value()
        check(f"{label}: {name} type", (await n.read_data_type()) == ua.NodeId(typ) and isinstance(v, py), repr(v))

    access = await temp.read_attribute(ua.AttributeIds.AccessLevel)
    check(f"{label}: Temperature read-only", access.Value.Value & (1 << ua.AccessLevel.CurrentWrite) == 0)
    try:
        await temp.write_value(ua.DataValue(ua.Variant(1.0, ua.VariantType.Double)))
        check(f"{label}: write to read-only refused", False)
    except ua.UaStatusCodeError as e:
        check(f"{label}: write to read-only refused", e.code == ua.StatusCodes.BadNotWritable, type(e).__name__)

    handler = Handler()
    sub = await client.create_subscription(200, handler)
    await sub.subscribe_data_change(await find(boiler, ["Plant", "Boiler", "Counter"]))
    await asyncio.sleep(3.5)
    vals = handler.values
    check(f"{label}: subscription delivers changes", len(vals) >= 3 and vals == sorted(vals), str(vals))
    await sub.delete()

    sp = await find(boiler, ["Plant", "Boiler", "Setpoint"])
    target = 61.5 if label == "None" else 62.5
    await sp.write_value(ua.DataValue(ua.Variant(target, ua.VariantType.Double)))
    await asyncio.sleep(2.5)
    check(f"{label}: write Setpoint reaches node", abs(await sp.read_value() - target) < 1e-9)
    try:
        await sp.write_value(ua.DataValue(ua.Variant(500.0, ua.VariantType.Double)))
        check(f"{label}: node-rejected write reported", False)
    except ua.UaStatusCodeError as e:
        check(f"{label}: node-rejected write reported", e.code != 0, str(e))


async def main():
    # 1. Security None, anonymous
    async with Client(URL) as c:
        endpoints = await c.get_endpoints()
        modes = sorted({(e.SecurityPolicyUri.split('#')[-1], e.SecurityMode.name) for e in endpoints})
        check("endpoints offered", ("Basic256Sha256", "SignAndEncrypt") in modes, str(modes))
        await run_session(c, "None")

    # 2. Basic256Sha256 SignAndEncrypt with a client certificate and a user name
    cert_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ua-client-pki")
    os.makedirs(cert_dir, exist_ok=True)
    from pathlib import Path
    cert, key = Path(cert_dir, "cert.der"), Path(cert_dir, "key.pem")
    await setup_self_signed_certificate(key, cert, "urn:lunalink:interop:asyncua", "localhost",
                                        [ExtendedKeyUsageOID.CLIENT_AUTH], {"commonName": "asyncua interop"})
    c = Client(URL)
    c.application_uri = "urn:lunalink:interop:asyncua"
    await c.set_security(SecurityPolicyBasic256Sha256, str(cert), str(key), mode=ua.MessageSecurityMode.SignAndEncrypt)
    c.set_user("operator")
    c.set_password("op-pass")
    async with c:
        await run_session(c, "Basic256Sha256")

    c = Client(URL)
    c.set_user("operator")
    c.set_password("wrong")
    try:
        async with c:
            check("wrong password refused", False)
    except Exception as e:
        check("wrong password refused", "BadUserAccessDenied" in repr(e) or "BadIdentityTokenRejected" in repr(e) or "BadIdentityTokenInvalid" in repr(e), type(e).__name__ + " " + str(e)[:80])

    print(f"{sum(results)}/{len(results)} passed")
    sys.exit(0 if all(results) else 1)


asyncio.run(main())
