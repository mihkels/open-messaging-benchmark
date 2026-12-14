Closes #

<!-- What changed and why, in a few sentences. -->

## Checklist

- [ ] The issue above is labelled `accepted` (not needed for maintainers).
- [ ] The title is a [Conventional Commit](https://www.conventionalcommits.org/), for example `fix: close consumers on shutdown`.
- [ ] `mise run build` passes locally, or `mvn verify` in every Maven root the change affects.
- [ ] Tests cover the behavior change. A new driver also adds a Testcontainers contract and a Compose case.
- [ ] Documentation is updated, and new non-blog pages are in the `mkdocs.yml` nav.
- [ ] An ADR is added in `docs/development/adr/`, or the change meets none of the triggers in CONTRIBUTING.md.

See [CONTRIBUTING.md](https://github.com/mihkels/open-messaging-benchmark/blob/main/CONTRIBUTING.md) for details.
