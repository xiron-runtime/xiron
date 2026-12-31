# Installation

**One product, one archive.** The `xiron` CLI and Xiron Engine (`xiron-engine`) ship together in a single archive. You install `xiron`, and the CLI locates and starts the bundled runtime for you — there is nothing else to install, start, or maintain.

There is no daemon to install and no service to manage. The CLI runs the Xiron runtime as needed: it starts a project runtime bound to loopback TCP, and later commands find it again through the project's runtime discovery record under `<project>/.xiron/runtime/`.

---

## Supported platforms

Release archives are published for the following platforms:

| Platform | Architectures |
| --- | --- |
| Linux | `amd64`, `arm64` |
| macOS | `amd64`, `arm64` |
| Windows | `amd64` |

Each archive contains both the `xiron` CLI and Xiron Engine (`xiron-engine`). On every platform the product is used the same way: you invoke `xiron`, and the CLI runs the runtime.

---

## Option 1 — Install an official release

### 1. Download the archive

Go to the [releases page](https://github.com/xiron-runtime/xiron/releases) and download the archive for your operating system and architecture:

```text
xiron-0.1.0-linux-amd64.tar.gz
xiron-0.1.0-linux-arm64.tar.gz
xiron-0.1.0-darwin-amd64.tar.gz
xiron-0.1.0-darwin-arm64.tar.gz
xiron-0.1.0-windows-amd64.zip
```

Every release also publishes `SHA256SUMS`, the expected cryptographic digests for every archive.

> [!IMPORTANT]
> Verify the archive checksum **before extracting**. See [Verifying the installation](#verifying-the-installation).

Prefer the latest release to keep up to date.

### 2. Extract the archive

The archive contains a single folder, `xiron/`, holding the product binaries.

**Linux / macOS (terminal):**

```bash
tar -xzf xiron-0.1.0-linux-amd64.tar.gz
```

**Windows (PowerShell):**

```powershell
Expand-Archive .\xiron-0.1.0-windows-amd64.zip -DestinationPath .
```

### 3. Put `xiron` on your PATH

Inside the `xiron/` folder you will find the `xiron` executable. Move or link it somewhere on your `PATH`:

```bash
sudo mv xiron/xiron /usr/local/bin/xiron
```

On Windows, add the extracted folder to your `PATH` environment variable, or move `xiron.exe` into a directory already on your `PATH`.

> [!TIP]
> Keep `xiron-engine` next to `xiron` in the same directory. When Xiron Engine is not found on the system `PATH`, the CLI falls back to an `xiron-engine` executable sitting beside itself — which is exactly the layout the release archive ships.

### 4. Verify

```bash
xiron version
```

That is the entire install. No daemon to configure, no service to start, no environment to initialize — the CLI starts the runtime on demand.

---

## Option 2 — Build from source

Building from source is only necessary when contributing, testing unreleased changes, or packaging a custom build.

### Prerequisites

- Go `1.26.5` or newer.
- Node.js — only needed for the TypeScript SDK, not required to build the CLI.

### Clone and build

```bash
git clone https://github.com/xiron-runtime/xiron.git
cd xiron
go build -o xiron ./application/cmd/xiron
```

`application` and `runtime` are separate Go modules in a workspace; the command above builds the CLI from within the workspace. The CLI locates Xiron Engine by falling back to an `xiron-engine` executable in its own directory, an `xiron-engine` build inside the source tree, or the system `PATH`; you can pin a specific runtime explicitly with `--engine-path <path>`.

Install the built binary wherever you keep executables:

```bash
sudo mv xiron /usr/local/bin/xiron
```

### Build the runtime separately

The CLI and the runtime are separate binaries. To build both for development:

```bash
go build -o xiron ./application/cmd/xiron
go build -o xiron-engine ./runtime/cmd/xiron-engine
```

### Version stamping

Local builds report the development version (`dev`). Official releases stamp the release version into the binary:

```bash
go build -ldflags "-X github.com/xiron-runtime/xiron/shared/version.Version=v0.1.0" \
  -o xiron ./application/cmd/xiron
```

See [scripts/release.sh](../scripts/release.sh) for the release build.

---

## Verifying the installation

### Check the version

```bash
xiron version
# e.g. xiron 0.1.0
```

### Verify the archive checksum

Compare the SHA-256 digest you compute locally with the one published in `SHA256SUMS`.

**Linux / macOS:**

```bash
shasum -a 256 xiron-0.1.0-linux-amd64.tar.gz
```

**Windows (PowerShell):**

```powershell
Get-FileHash .\xiron-0.1.0-windows-amd64.zip -Algorithm SHA256
```

The digest shown must match the published value exactly.

### Smoke-test the full flow

The maintained end-to-end smoke test is the TypeScript [release-pipeline flagship](../examples/release_pipeline/README.md). From a repository checkout:

```bash
pnpm install --frozen-lockfile
pnpm --filter @xiron/sdk build
pnpm --dir examples/release_pipeline typecheck
pnpm --dir examples/release_pipeline test
pnpm --dir examples/release_pipeline build:runtimes

cd examples/release_pipeline
xiron --engine-path /path/to/xiron-engine provider build
PATH="$PWD/node_modules/.bin:$PWD/../../node_modules/.bin:$PATH" xiron --engine-path /path/to/xiron-engine build
```

Start the project runtime in one terminal:

```bash
PATH="$PWD/node_modules/.bin:$PWD/../../node_modules/.bin:$PATH" xiron --engine-path /path/to/xiron-engine
```

In a second terminal, from `examples/release_pipeline`, run the default offline gate:

```bash
xiron run release-gate --format json
```

A successful run returns `approved: true`, the fixture release ID, three validation checks, an aggregate manifest digest, and workspace exit code 0. The optional `release-publish` Assembly returns a simulation dispatch acknowledgement; `upstream-status` performs a public GitHub REST request and requires network access.

These commands and outputs are exercised by CI. The full repository validation command is `./scripts/script.sh`; see [Getting Started](./GETTING_STARTED.md) for the complete walkthrough and the detached durability test.

---

## Uninstalling

Remove the binary from your PATH:

```bash
sudo rm /usr/local/bin/xiron
```

If you want to remove local state created by the CLI and the runtime (registered assemblies, instances, installed modules, and per-project runtime records), delete the Xiron directory under your home folder:

```bash
rm -r ~/.xiron
```

Also delete any project-local `.xiron/` directories in projects you no longer need.

> [!WARNING]
> Removing `~/.xiron` destroys installed modules, registered assemblies, and execution history. Do it only if you really want a clean slate.

---

## System requirements

- A 64-bit operating system from the [supported table](#supported-platforms).
- Disk space for the binaries (tens of megabytes) plus whatever space registered assemblies, installed modules, and execution records occupy under `~/.xiron`.
- On Linux, the executable bit must be set (true after extraction from a release archive).

External modules are hosted out-of-process by the runtime; executing them has the same system requirements as the module's own platform target.

---

## Notes for Linux users

Release archives are built for glibc-based Linux distributions (`amd64` and `arm64`). If you are on a minimal distribution, verify the runtime starts as part of the [smoke test](#smoke-test-the-full-flow).

---

## Troubleshooting

<details>
<summary><strong>`xiron: command not found`</strong></summary>

The binary is not on your `PATH`. Move it onto the `PATH` as in [step 3](#3-put-xiron-on-your-path), then log out and back in or reopen the terminal.

</details>

<details>
<summary><strong>`xiron version` prints nothing / errors</strong></summary>

The binary may be for a different platform, or the archive was extracted partially. Verify the checksum and that you are executing the matching platform build.

</details>

<details>
<summary><strong>Registration fails when the walkthrough references an external module</strong></summary>

External modules must be resolvable through a configured registry. The shipped examples use only built-in modules and need no registry. See [docs/MODULES.md](./MODULES.md) for configuring registries.

</details>

<details>
<summary><strong>The runtime cannot be found</strong></summary>

The CLI looks for `xiron-engine` beside itself, then in the source tree, then on the system `PATH`. If none is found it reports `xiron-engine runtime not found`. Keep `xiron-engine` next to `xiron` as the release archive ships it, or pass `--engine-path <path>` to point at the runtime binary explicitly.

</details>

---

## Releasing

> [!NOTE]
> This section is for maintainers of the Xiron repository. End users never run it.

Each distributable artifact has its own version line and its own tag prefix, so the layers move independently without overwriting each other's releases. Everything is published through **tag-driven GitHub Actions workflows**. Registry credentials live only in the GitHub `release` **environment** as secrets — never in this repository — and environment protection rules (required reviewers, wait timers) can gate every publish job.

| Artifact | Registry | Tag | Workflow | Credentials |
| --- | --- | --- | --- | --- |
| `xiron` CLI + Xiron runtime binaries | GitHub Releases | `v*` | `.github/workflows/release.yml` | `GITHUB_TOKEN` (built in) |
| `@xiron/sdk` | npm | `sdk-v*` | `.github/workflows/publish-sdk.yml` | `NPM_TOKEN` secret (`release` environment) |
| `Xiron.Executor` | NuGet | `dotnet-v*` | `.github/workflows/publish-executor-dotnet.yml` | `NUGET_API_KEY` secret (`release` environment) |
| `shared` Go module | Go module proxy | `shared/v*` | `.github/workflows/publish-go-sdk.yml` | none (tags only) |
| `packages/executor-sdks/golang` | Go module proxy | `packages/executor-sdks/golang/v*` | `.github/workflows/publish-go-sdk.yml` | none (tags only) |

One-time GitHub setup shared by npm and NuGet: **Settings → Environments → New environment** named `release`, then add the environment secrets `NPM_TOKEN` and `NUGET_API_KEY` described below. Because the publish jobs declare `environment: release`, GitHub scopes the secrets to those jobs only; any protection rules on the environment gate the publish.

The binary release (`v*`) is handled by `release.yml` together with `scripts/release.sh`; its `gh release create` step runs with the built-in `GITHUB_TOKEN`. CI (`ci.yml`) validates Go, the TypeScript SDK, and the release build matrix on every branch push and pull request; release tags are excluded so each artifact's publish workflow owns its tag.

### npm — `@xiron/sdk`

One-time setup: create an npm **automation or granular access token** with publish rights for the `@xiron` scope ([npmjs.com → Access Tokens](https://www.npmjs.com/settings)), and store it as the `release`-environment secret `NPM_TOKEN`. The workflow publishes with `--provenance`, so every release also carries a signed GitHub-backed attestation (verify with `npm view @xiron/sdk dist.attestations`); provenance needs `id-token: write`, which the workflow already grants.

> [!IMPORTANT]
> The `@xiron` npm scope must be owned by an npm account you control before the first publish. Create or claim the scope, then set the token.

```bash
git tag sdk-v0.1.0
git push origin sdk-v0.1.0
```

The tag version replaces the version in `package.json` before publishing; the tag is the source of truth.

### NuGet — `Xiron.Executor`

One-time setup: create an **API key** on [nuget.org](https://www.nuget.org) scoped to the `Xiron.Executor` package with **Push** rights (https://www.nuget.org → API keys → Generate Key), and store it as the `release`-environment secret `NUGET_API_KEY`. Rotate the key before it expires; the workflow reads only that secret.

```bash
git tag dotnet-v0.1.0
git push origin dotnet-v0.1.0
```

The tag version is passed to `dotnet pack`/`dotnet build` as `-p:Version`.

### Go modules — `shared` and `packages/executor-sdks/golang`

Go modules have no upload step: a version is published by pushing a tag whose prefix matches the module path. There is one ordering constraint: consumers **ignore** a module's local `replace` directives, so the executor SDK — whose `go.mod` currently `replace`s `shared` with the local checkout — can only be published after `shared` is public and the replace has been removed. The `publish-go-sdk.yml` workflow enforces this: it fails the executor-SDK tag if the replace (or its placeholder version) is still present.

```bash
# 1. publish shared first
git tag shared/v0.1.0
git push origin shared/v0.1.0

# 2. merge the commit that removes the replace from
#    packages/executor-sdks/golang/go.mod and pins the published
#    github.com/xiron-runtime/xiron/shared version

# 3. then publish the executor SDK
git tag packages/executor-sdks/golang/v0.1.0
git push origin packages/executor-sdks/golang/v0.1.0
```

`publish-go-sdk.yml` validates the tagged module (gofmt, `go vet`, `go test`, `go build`) and verifies the tag prefix matches the module path, so a mistyped tag cannot silently declare a version.

### Version synchronization and verification

Each artifact carries its own version and is versioned independently — `@xiron/sdk` from `packages/assembly-sdks/typescript/package.json`, `Xiron.Executor` from `packages/executor-sdks/dotnet/Directory.Build.props`, Go modules from the git tag itself. The tag always overrides the checked-in version at release time; update the checked-in version in the same change that prepares a release if you want the repository to reflect the published version outside of CI.

Verify a published release with `npm view @xiron/sdk version` (plus `dist.attestations` for provenance), `dotnet nuget search Xiron.Executor`, and `go list -m github.com/xiron-runtime/xiron/shared@v0.1.0` through the public proxy.

---

## Related

| | |
| --- | --- |
| **Getting started** | The full run-through — [docs/GETTING_STARTED.md](./GETTING_STARTED.md) |
| **CLI reference** | Every `xiron` command and flag — [application/README.md](../application/README.md) |
| **Modules & Executors** | The unified module model — [docs/MODULES.md](./MODULES.md) |


## Default Xiron locations

Xiron uses these locations:

- Global configuration: `~/.config/xiron/config.yaml`
- Project state: `<project>/.xiron/`
- Engine data: `~/.local/share/xiron/`
- Installed Executors: `~/.xiron/executors/`
- Local Engine socket: `~/.xiron/xiron-engine.sock`

Configure deployments with the `XIRON_*` environment namespace. Legacy environment variables and legacy data-directory aliases are not supported.
