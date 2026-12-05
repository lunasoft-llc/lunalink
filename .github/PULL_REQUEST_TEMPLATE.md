## What does this change?

<!-- One or two sentences. Link the issue it closes, for example "Closes #12". -->

## How was it tested?

<!-- New or changed tests, and how you ran them. -->

## Checklist

- [ ] `dotnet build -c Release` and `dotnet test tests/LunaLink.Tests` pass locally.
- [ ] The change has a test that fails without it (or explains why it cannot).
- [ ] Wire-format changes update `docs/PROTOCOL.md` and stay compatible through a capability token.
- [ ] User-visible changes have an entry under "Unreleased" in `CHANGELOG.md`.
- [ ] No credentials, private certificates or production endpoints are included.
