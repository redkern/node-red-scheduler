# Release

This package publishes only from `.github/workflows/release.yml`; do not run `npm publish` from a workstation (`publishConfig.provenance` makes a local publish fail, and `prepublishOnly` runs the release gate).

## Versions

- `1.0.0-rc.N` (and `-alpha.N`, `-beta.N`): the workflow runs every gate and creates a GitHub pre-release with the packed tarball. Nothing goes to npm.
- `1.0.0` and later: the same gates, then npm publish through OIDC with provenance and a GitHub release.

A stable tag is created only after the human gates of [docs/release-checklist.json](docs/release-checklist.json) pass for the exact commit: usability test (3 junior or middle developers, 6 tasks of spec section 11, at most 2 minutes each), light and dark theme check, and review by someone other than the author.
The stable release check requires each human gate to have `"status": "passed"`. This is not proof of approval of the tagged SHA: record the independent review externally against the final commit, after all checklist and code changes.

## One-time setup

The npm package and the GitHub repository must be public for npm provenance. In npmjs package settings, add a **GitHub Actions Trusted Publisher** with these exact values:

- GitHub owner: `redkern`
- Repository: `node-red-scheduler`
- Workflow filename: `release.yml`
- Environment: `npm`

A Trusted Publisher can only be added to a package that already exists. For the very first npm publish (1.0.0) only: create a granular npm token with publish rights on `@redkern` and a short expiry, store it as the `NPM_BOOTSTRAP_TOKEN` secret of the `npm` environment, push the tag, then add the Trusted Publisher above, delete the secret and revoke the token. Later releases use OIDC only; never store a long-lived `NPM_TOKEN`. In GitHub, create the `npm` environment with required reviewers and protect `v*` tags so only release maintainers can create them.

## Release order

1. Set the version in `package.json` and `package-lock.json` and add a dated `CHANGELOG.md` entry (`## 1.0.0 - YYYY-MM-DD`).
2. Run `npm run build` and commit `resources/scheduler-core.js` if it changed.
3. Push the commit to `main` and wait for CI (Node.js 22/24 x Node-RED 4.1/5, Redis integration, Playwright editor tests).
4. Push the matching tag, for example `v1.0.0-rc.1` or `v1.0.0`. The workflow runs the audit, `check:release`, 100% coverage, 1000 s Redis-coordination and durable Redis Cluster consumer-recovery soaks, browser tests, and a smoke install of the packed tarball before releasing. The durable soak kills a Node-RED consumer; it does not simulate Redis-node failover.
5. For npm releases verify `npm view @redkern/node-red-scheduler@<version> dist.attestations`, then install the package in a clean Node-RED user directory.
