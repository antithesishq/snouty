---
name: Release Snouty
description: This skill should be used when the user asks to "release snouty", "cut a release", "cut a pre-release", "cut an rc", "bump the version", "create a release", or provides a version like "release snouty v0.2.0" or "release snouty v0.7.0-rc.1".
---

# Release Snouty

Perform a versioned release of snouty by updating `CHANGELOG.md`, bumping `Cargo.toml`, building, testing, and committing. The release commit lands on `main` through a pull request, so the user audits it before it merges. Tag the merged commit on `main` and push the tag; the tag push starts the release workflow.

## How the changelog reaches GitHub Releases

cargo-dist reads the top-level `CHANGELOG.md` when the release tag is pushed. It finds the section for the version and puts it in the GitHub Release body. The matching rules are:

1. A heading with the exact version (e.g. `# Version 0.7.0`) matches that version.
2. A pre-release (e.g. `0.7.0-rc.2`) with no exact heading falls back to the stable heading (`# Version 0.7.0`), then to the `# Unreleased` heading. cargo-dist rewrites the heading to include the pre-release version in the GitHub Release.
3. A stable version matches only its exact heading. A missing heading does not fail the release; cargo-dist just omits the notes.

The convention: only the release PR edits `CHANGELOG.md`. Step 2 writes the notes from the code. `CHANGELOG.md` holds at most one pre-release section: the one for the newest pre-release of the next version, e.g. `# Version 0.7.0-rc.2 (YYYY-MM-DD)`. It lists the changes since the last stable release. Each new pre-release replaces that section, and the stable release replaces it with the section for the version.

## Pre-releases

The procedure for a pre-release (`-rc.N` suffix) is the same as for a release, except for the changelog heading in step 2. When the user asks for a pre-release without a full version (e.g. "cut an rc for 0.7.0"), pick the next rc number — list existing tags with `git tag -l 'v0.7.0-rc.*'` and use N+1 of the highest, or `-rc.1` when there are none.

## Release Procedure

### 1. Parse and Validate the Version

Extract the version from the user's input. Accept formats like `v0.2.0`, `0.2.0`, or `v0.7.0-rc.1`. Strip the leading `v` to get the bare semver. If `-rc.N` is specified, this is a pre-release.

Run all of the following sanity checks before making any changes:

- Validate the version matches `MAJOR.MINOR.PATCH` where each component is a non-negative integer, optionally followed by `-rc.N` where N is a positive integer.
- Read `Cargo.toml` and extract the current version.
- Confirm the new version is strictly greater than the current version under semver ordering (compare major, then minor, then patch; a pre-release sorts before its release, so `0.7.0-rc.1` < `0.7.0`, and `0.7.0-rc.2` > `0.7.0-rc.1`).
- Confirm the git tag `vX.Y.Z[-rc.N]` does not already exist (`git tag -l vX.Y.Z[-rc.N]`).
- Confirm the working tree is clean (`git status --porcelain` returns empty).
- Confirm the current branch is `main`.

If any check fails, report the issue clearly and stop.

### 2. Write the Release Notes in CHANGELOG.md

Write the notes from the code that changed, not from PR descriptions. A description can show an approach that changed in review. A later PR can also change the behavior again.

Find the most recent stable tag `vPREV` (not an `-rc.N` tag) with `git tag -l 'v[0-9]*' --sort=-v:refname | grep -v -- -rc | head -1`. Read the changes that the user sees since `vPREV`:

- The commands, flags, defaults, and help text: `git diff vPREV..HEAD -- src/cli.rs`.
- The specs, which record the behavior that the user sees: `git diff vPREV..HEAD -- specs/ specs_engine/`. A changed or removed assertion in an existing spec often marks a breaking change.
- The user docs: `git diff vPREV..HEAD -- README.md COOKBOOK.md`.
- The release packaging: `git diff vPREV..HEAD -- dist-workspace.toml .github/workflows/release.yml`. A new `cargo-dist-version` can change the installers. Read the cargo-dist release notes for each version in that range with `gh release view vN -R axodotdev/cargo-dist`.

Then list the commits with `git log --oneline vPREV..HEAD`. Each squash-merge subject ends in `(#N)`. When the diffs above do not explain a change, read its commit with `git show <sha>`. Use the PR number only to link the entry. Do not skip a commit because of its title: a dependency or CI commit can change the platforms or the installers.

When `CHANGELOG.md` has a section for an earlier pre-release of this version, use it as a draft. Check each draft entry against the code, then read the changes since that pre-release's tag the same way, with `vX.Y.Z-rc.M` in place of `vPREV`.

Write the notes at the level of commands, flags, and major changes to output or behavior. Follow these rules:

- Write one entry per command or feature. Merge the PRs that changed the same command into one entry.
- Leave out implementation detail, internal-only changes (refactors, tests, CI, contributor docs), and small changes to the wording of help or messages. Keep a CI or dependency change that changes the platforms or the installers.
- Write each entry as the net change relative to `vPREV`. When a feature is new in this release, describe the feature once; do not list the iterations that built it (e.g. a rewrite of a command that did not exist in the previous release is part of the feature, not an entry). When one change since `vPREV` reverses another, leave out both.
- Put the breaking changes first, then the other changes, largest first. A breaking change can make a command, script, or config that worked with `vPREV` fail or act differently: a removed or renamed command or flag, a changed default, a new requirement on input, a changed `--json` shape, or a higher platform requirement. Start each with `**Breaking**:` and tell the user what to do instead.
- Link every PR that contributes to an entry with the public base URL, e.g. `([#176](https://github.com/antithesishq/snouty/pull/176))`. Do not use the exe proxy hostname.

Put the notes above the newest version section, under `# Version X.Y.Z-rc.N (YYYY-MM-DD)` for a pre-release or `# Version X.Y.Z (YYYY-MM-DD)` for a stable release, with today's date. Remove the section of the earlier pre-release; the new section replaces it.

Verify the result parses: `parse-changelog CHANGELOG.md X.Y.Z[-rc.N]` must print the new section. Install the CLI with `cargo install parse-changelog` if it is missing. cargo-dist uses this same library, so this check proves the GitHub Release will pick up the notes.

### 3. Bump the Version in Cargo.toml

Edit the `version = "..."` line in `Cargo.toml` to the new version. The
`snouty-macros` crate is versioned in lockstep: bump its `version` in
`snouty-macros/Cargo.toml` and the `=`-pinned version on the
`snouty-macros` dependency in the root `Cargo.toml` to the same value.

Set every `version` field in `server.json`, the MCP Registry entry, to the
same value: the top-level one and the package one. A test in `tests/mcp.rs` fails when any differs from the Cargo.toml version.

### 4. Build

Run `cargo build` to update `Cargo.lock` and verify the project compiles.

### 5. Run Tests

Run `cargo nextest run` to ensure everything passes. If tests fail, stop and report.

### 6. Open a PR with the Release Commit

Create a release branch off `main`. The name must start with `release/`,
because `.github/workflows/slow-tests.yml` triggers on that prefix: a
release ships the exact tree on this branch, so the nix and macOS Intel
legs must pass before the PR merges rather than after the tag is cut.

```
git switch -c release/vX.Y.Z
```

Stage only `Cargo.toml`, `snouty-macros/Cargo.toml`, `Cargo.lock`, `server.json`, and `CHANGELOG.md`. If there are any other changes abort. Then commit with message:

```
chore: Release snouty version X.Y.Z
```

Push the branch and open the PR, as AGENTS.md, section "Pull requests", says.
The body says which version this releases and what the changelog section
covers.

Do not tag anything yet. The tag belongs on the commit that lands on `main`.

### 7. Wait for the PR to Merge

Follow the PR until it merges, as AGENTS.md, section "Pull requests", says.
When no tool can wake you on the merge, tell the user now that the release
still needs its tag, and to ask you for step 8 after the merge.

The merge is the user's call: they review the release commit in the PR, and
the PR merges only after they approve it. Do not merge it yourself.

### 8. Tag the Commit on main

Once the PR merges, return to `main` and take the merged commit:

```
git switch main && git pull
```

Confirm `HEAD` is the release commit: the `version` in `Cargo.toml` must read
`X.Y.Z`, and `git log --oneline -1` must show the release message. A squash
merge rewrites the commit, so the sha on `main` differs from the sha on the
branch. Tag `main` itself, never the branch commit.

Create an annotated tag and push it:

```
git tag -a vX.Y.Z -m "chore: Release snouty version X.Y.Z"
git push origin vX.Y.Z
```

The tag push runs the release workflow, which publishes the crates and
creates the GitHub Release. There is no manual publish step.

### 9. Report the Result

Show the user:

- The tagged commit: `git log --oneline -1`
- The tag: `git show vX.Y.Z --no-patch`
- The release workflow run, so they can follow it: `gh run list --limit 3`
