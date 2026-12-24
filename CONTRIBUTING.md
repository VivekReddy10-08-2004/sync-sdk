# Contributing

Thank you for improving Sync SDK. Bug reports, documentation fixes, tests, and
focused code changes are welcome.

## Before you start

- Search existing issues and pull requests before opening a duplicate.
- Open an issue before a large change so its behavior and scope can be agreed.
- Report security problems privately as described in [SECURITY.md](SECURITY.md).

## Make a change

Clone the repository and follow the [agent workflow](AGENTS.md) for setup,
implementation, and core checks. Use the [implementation map](docs/implementation/README.md)
to locate the feature contract and targeted tests.

For database-specific changes, also run the relevant [live adapter tests](TESTING.md#live-integrations)
against a disposable service. Keep generated databases and test artifacts in
ignored local paths.

## Commit certification and license

This project uses the [Developer Certificate of Origin 1.1](https://developercertificate.org/)
instead of a separate Contributor License Agreement. Add a `Signed-off-by` line
to every commit with:

```sh
git commit --signoff
```

The sign-off certifies that you wrote the contribution, have the right to submit
it, and understand that it is public. Use your real name and an email address you
control. If needed, add a sign-off to your latest commit with
`git commit --amend --signoff`.

Contributions are accepted under the repository's [MIT License](LICENSE), using
the same license for incoming contributions and outgoing releases. You retain
copyright in your contribution. This policy does not transfer your copyright or
give the project permission to relicense your work under incompatible terms.

## Pull requests

Explain the problem and resulting behavior, link related issues, and include the
commands used for validation. Maintainers may ask for changes to keep the public
API, storage guarantees, and documentation consistent.
