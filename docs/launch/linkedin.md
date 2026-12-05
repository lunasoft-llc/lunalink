# LinkedIn post (draft, not posted)

Audience: industrial automation and SCADA engineers. Check the NuGet download count before posting if you mention it.

---

Every SCADA engineer has seen this trend: a flat line for 20 minutes, then the values come back as if nothing happened.

The PLC kept running. The gateway kept reading. The link to the control room dropped, and whatever was in flight was gone.

We built LunaLink to close that gap, and it is now open source (MIT).

What it does on the link between edge and master:

🔹 Store-and-forward by default. Every batch of tag values is written to a local outbox on the edge node and deleted only after the master application confirms it was processed, not just received.
🔹 No duplicates, no silent gaps. Each batch carries a durable sequence number. The master drops resends after a reconnect and reports missing data instead of hiding it.
🔹 Remote writes that run once. A setpoint write carries a command ID and an expiry. If the link drops mid-command and the master retries, the node returns the stored result instead of writing twice.
🔹 From edge PCs to microcontrollers. A .NET library for master and node, plus nodes for ESP32 (C), Python and Go.

It does not replace MQTT, Sparkplug B or OPC UA. It covers the edge-to-master link and hands data on to them through an MQTT bridge (JSON or Sparkplug B) and an OPC UA server facade, both in preview.

You can watch it handle an outage in about a minute: one command starts a master, two edge nodes and a network fault, and prints how many batches were lost (0) or duplicated (0).

👉 https://github.com/lunasoft-llc/lunalink

I'd value feedback from people who run telemetry over cellular, radio or plant Wi-Fi: what does your current setup do when the link drops?

#SCADA #IndustrialAutomation #IIoT #OpenSource #dotnet
