# Awesome lists (drafts, no pull requests opened)

Checked on 2026-12-05 by reading each README and contributing guide on GitHub. Re-check the section and the rules right before opening a pull request: these lists change. Open one pull request per list, from a branch other than `master`.

## Lists that exist

### quozd/awesome-dotnet

- Link: https://github.com/quozd/awesome-dotnet
- Section: **Protocols** (alternatives: Networking, IoT is not a section)
- Format: `* [Name](link) - Description` (bullets with `*`; one link per pull request; put the project link in the PR description).
- Entry:

```markdown
* [LunaLink](https://github.com/lunasoft-llc/lunalink) - Store-and-forward telemetry protocol for SCADA and IIoT: durable SQLite outbox, sequence-based duplicate and gap detection, idempotent remote writes.
```

### HQarroum/awesome-iot

- Link: https://github.com/HQarroum/awesome-iot
- Section: **Protocols and Networks**, "Application layer" subsection (alternative: Libraries and Tools)
- Format: `- [Name](link) - Description.` with `-` bullets. Sub-lists are alphabetical (case-insensitive). For GitHub projects they ask for the repository description, so set the GitHub "About" text first and copy it.
- Entry (assuming the About text matches the README tagline):

```markdown
- [LunaLink](https://github.com/lunasoft-llc/lunalink) - Lossless store-and-forward telemetry from edge nodes to SCADA, even over flaky links.
```

### phodal/awesome-iot

- Link: https://github.com/phodal/awesome-iot
- Section: **Protocol Library** (alternatives: Platform, which holds SCADA/HMI entries)
- Format: `* [Name ★ stars ⧗ forks](link) - Description.` New links go at the bottom of the category. Descriptions start with a capital letter, avoid "A"/"The" at the start and end with a full stop. The README says not to submit projects that have not been updated in the last 6 months.
- Entry (fill in the current star and fork counts):

```markdown
* [LunaLink ★ 0 ⧗ 0](https://github.com/lunasoft-llc/lunalink) - Store-and-forward telemetry protocol and .NET library for SCADA, with ESP32, Python and Go nodes.
```

### agucova/awesome-esp

- Link: https://github.com/agucova/awesome-esp
- Section: **Libraries**
- Format: `* [Name](link) - Description.` The entry must be specific to ESP8266/ESP32, so link the ESP32 repository, not the .NET one. Links must use HTTPS and avoid redirects.
- Entry:

```markdown
* [LunaLink for ESP32](https://github.com/lunasoft-llc/lunalink-esp32) - ESP-IDF component for lossless telemetry over flaky Wi-Fi: flash outbox, sequence numbers, idempotent writes, TLS 1.3.
```

## Lists I could not find

- **awesome-industrial-protocols**: `github.com/Spruik/awesome-industrial-protocols` returns 404. I did not find another repository with this name. Search GitHub for it before giving up.
- **awesome-iiot**: `github.com/value-iiot/awesome-iiot` returns 404, and I did not search further. Find the real awesome-iiot repository on GitHub and check its format before submitting.

## Not checked

- **awesome-esp32**: not checked. `agucova/awesome-esp` above covers ESP32.
- .NET newsletters (The Morning Brew, C# Digest) are not awesome lists; they take submissions by email or form.
