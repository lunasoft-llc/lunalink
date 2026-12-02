# Contributing

Bug reports, fixes and improvements are welcome. For a larger change, such as a new message type or a change to delivery semantics, open an issue first so the design can be agreed before you write code.

## Building and testing

```shell
dotnet build -c Release
dotnet test tests/LunaLink.Tests
```

Every change needs a test that fails without it. All tests must pass before a pull request is merged.

## Protocol changes

The wire format is specified in [docs/PROTOCOL.md](docs/PROTOCOL.md) and implemented by other nodes, including [LunaLink for ESP32](https://github.com/lunasoft-llc/lunalink-esp32). A change that affects frames or messages must:

- update the specification in the same pull request;
- stay compatible with existing nodes and masters, for example by negotiating a new capability token instead of changing an existing message.

## Pull requests

- Keep each pull request focused on one change.
- Write commit messages in the [Conventional Commits](https://www.conventionalcommits.org/) style, for example `fix: close the client connection when LunaLinkClient stops`.
- Never include credentials, private certificates or production endpoints.

By contributing you agree that your contribution is licensed under the [MIT License](LICENSE).
