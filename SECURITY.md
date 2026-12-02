# Security

## Supported versions

Security fixes go into the latest minor release on [NuGet](https://www.nuget.org/packages/LunaLink). Upgrade to the newest 1.2.x before reporting a problem.

## Reporting a vulnerability

Please do not open a public issue for a security problem. Report it privately through **Security → Report a vulnerability** on this repository, or through the contact channel at [lunasoft.az](https://lunasoft.az).

Include the LunaLink version, whether the node or the master is affected, and the steps or frames needed to reproduce it. We aim to answer within a few working days and to release a fix before the details are made public.

Never attach authentication tokens, certificate passwords, private certificates or unsanitized production logs.

## Scope

LunaLink authenticates nodes with a shared token. Without TLS that token and all traffic travel in plain text, so production deployments should enable TLS (see the README). Reports about plain-text deployments are welcome when they show a weakness beyond that documented trade-off.
