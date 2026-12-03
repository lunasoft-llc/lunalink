# Security

## Supported versions

Security fixes go into the latest minor release on [NuGet](https://www.nuget.org/packages/LunaLink). Upgrade to the newest 2.0.x before reporting a problem.

## Reporting a vulnerability

Please do not open a public issue for a security problem. Report it privately through **Security → Report a vulnerability** on this repository, or through the contact channel at [lunasoft.az](https://lunasoft.az).

Include the LunaLink version, whether the node or the master is affected, and the steps or frames needed to reproduce it. We aim to answer within a few working days and to release a fix before the details are made public.

Never attach authentication tokens, certificate passwords, private certificates or unsanitized production logs.

## Scope

LunaLink authenticates nodes with a shared token, per-node tokens or client certificates bound to the NodeId (see section 11 of the [specification](docs/PROTOCOL.md)). Without TLS, tokens and all traffic travel in plain text, so production deployments should enable TLS and per-node credentials. Reports about plain-text or shared-token deployments are welcome when they show a weakness beyond those documented trade-offs.

## Reviews

- [Security review of LunaLink 2.0](docs/security-review-2.0.md) (2026-12-03): an internal review of the protocol, the .NET library and the C node, with every finding and its status. An independent external review is planned and will be linked here.
