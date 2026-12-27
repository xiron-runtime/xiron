# Modules and Executors

**Status:** V1 architecture and authoring contract proposal. The legacy Executor implementation remains in the repository during migration; this document describes the target Module/Executor model and distinguishes proposed behavior from existing implementation.

This document defines Module identity and manifests, Executor independence, process and WASM hosting, transports, schemas, build and artifact rules, environment handling, package installation, CLI invocation, security, and subsystem boundaries.

## Public API principle: simplicity by default

Simplicity is a V1 product requirement, not a stylistic preference. A user should be able to create a project, declare or import a Module, and run `xiron build` without learning the internal package lifecycle, runtime backend, transport protocol, lock implementation, or artifact-store model.

The default path must provide sensible behavior without requiring users to:
- call `module add`, `module install`, `module build`, `module pack` and `module verify` as a mandatory sequence;
- repeat Executor or operation routing metadata on every Export;
- hand-write schemas that can be generated from ordinary TypeScript interfaces/type aliases;
- declare the default protocol, transport or process/WASM hosting kind;
- write application code that detects Xiron, inspects reserved environment variables, or branches on a protocol version.

The lower-level commands, explicit JSON Schema, Executor overlays and persistent transports remain available for publishing, debugging and advanced use. They are not prerequisites for ordinary project development. Defaults must not weaken lockfile determinism, schema validation, artifact verification, isolation or security. When a choice is safe and deterministic, Xiron should make it once in the owning subsystem rather than expose the choice to every user.

### Public API review rules

A V1 public API change should satisfy these rules:

1. **One obvious happy path.** A typical project should build and run with `xiron build` and `xiron run`; no multi-command bootstrap ritual.
2. **Infer what Xiron can know.** Do not ask users to repeat a single Executor mapping, an Export's obvious operation name, fixed protocol version, or runtime kind determinable from the artifact target.
3. **Declare business contracts once.** A TypeScript type is the input/output source of truth; non-TypeScript authors use ordinary JSON Schema. Do not require a second schema DSL or per-Export source-path boilerplate.
4. **Hide host mechanics from handlers.** Process/WASM selection, protocol envelopes, transport negotiation, reserved variables and worker lifecycle belong to the Xiron host or an optional SDK adapter, not application business logic.
5. **Use progressive disclosure.** Explicit build, package, install, verify, transport and runtime controls remain available, but appear as advanced/release workflows rather than mandatory public ceremony.
6. **Make the simple and explicit paths equivalent.** The orchestrated path and lower-level commands must share the same validators, resolver, builder, packager, installer and runtime interfaces. Convenience must not fork semantics or bypass integrity/security checks.
7. **Reject unexplained complexity.** Every required public field, command and abstraction must have a concrete user-facing purpose that cannot be safely inferred or handled internally.
## 1. Domain model

| Term | Meaning |
|---|---|
| Assembly | A source or canonical orchestration document describing invocation scopes, dependencies, data flow and results. |
| Capability | A logical operation declared in an Assembly. It is not an executable. |
| Module | A versioned installable package containing public Exports, dependency metadata and one or more Executors. |
| Export | A public, typed Module operation. It resolves to exactly one Executor and operation after applying Module defaults. |
| Executor | An implementation serving one or more operations. It may be a native binary, script, managed application or WASM module. |
| Executor artifact | Immutable, platform-qualified bytes used to run an Executor. |
| Executor Runtime | Xiron Engine's host/backend that loads, starts, communicates with, supervises and stops an Executor. |
| Executor Instance / worker | A live process, WASM instance or other runtime realization. |
| Transport | The wire binding used between Xiron Engine and an Executor, independent of the semantic protocol. |

**Do not conflate an Executor with its runtime.** `process` and `wasm` are hosting runtime kinds. They are not Executor types, programming languages or artifact formats.

One Module may contain multiple Executors. One Executor may implement multiple operations. For a single-Executor Module, Exports need no routing fields. For a multi-Executor Module, one `defaultExecutor` supplies the usual route and individual Exports override it only when necessary. The operation name defaults to the public Export name.

## 2. Xiron document kinds and configuration files

Every Xiron-owned configuration, manifest and canonical document has a lowercase `kind` and a versioned `apiVersion`. The `kind` identifies the document; a nested `runtime.kind` identifies the hosting backend.

| Document | File | `apiVersion` | `kind` |
|---|---|---|---|
| Global user configuration | `~/.config/xiron/config.yaml` | `xiron/config/v1` | `user-config` |
| Project configuration | `xiron.config.yaml` or `xiron.config.json` | `xiron/project/v1` | `project` |
| Assembly source / canonical Assembly document | `assembly.yaml`, `assembly.json` or generated IR | `xiron/assembly/v1` | `assembly` |
| Module manifest | `xiron.module.yaml` or `xiron.module.json` | `xiron/module/v1` | `module` |
| Optional Executor overlay | `xiron.executor.yaml` or `xiron.executor.json` | `xiron/executor/v1` | `executor` |
| Module lock | `xiron.modules.lock` | `xiron/module-lock/v1` | `module-lock` |
| Provider runtime descriptor | `provider.runtime.json` | `xiron/provider/v1` | `provider-runtime` |

The global user configuration owns machine-level runtime defaults and cannot declare project Assembly identity or entries. Project configuration owns project identity, Assembly entries and Module dependencies. Provider runtime descriptors describe hosting backends and remain separate from application Modules/Executors. Existing legacy `runtime.json`, `provider.runtime.json` and Assembly documents retain their legacy discriminators while their compatibility readers are required; new V1 documents use the lowercase kinds in this table.

Third-party tool files such as `package.json`, `tsconfig.json`, `go.mod`, `.csproj` and Cargo manifests are not Xiron documents and do not need Xiron `kind` fields. Generated internal state/records are not authoring configuration documents and are governed by their own versioned record contracts.

A project configuration therefore begins with `apiVersion: xiron/project/v1` and `kind: project`. An Assembly source or canonical Assembly document begins with `apiVersion: xiron/assembly/v1` and `kind: assembly`. The Module and optional Executor examples below use the corresponding `module` and `executor` kinds.

### 2.1 Project configuration and default build behavior

A V1 project uses one project document and one dependency lock:

```yaml
apiVersion: xiron/project/v1
kind: project

name: release-pipeline
lang: typescript

assemblies:
  - name: release-gate
    entry: assemblies/release-gate.ts
    default: true

modules:
  dependencies:
    "@acme/release-automation": "^1.0.0"
  # Optional extra local Module roots. ./modules is discovered by convention.
  localModules:
    - ./modules

runtime:
  workers:
    max: 4

permissions:
  filesystem:
    roots: [fixtures]
  http:
    allowedHosts: [api.github.com]
```

`modules.localModules` replaces the previous `modules.localRoots` name. Its entries identify local Module source roots/discovery locations; project-local `./modules` is discovered by convention, so the common project can omit this field. A local Module referenced by an Assembly import is included in the build without a separate `xiron module add` command. A Registry-hosted Module must have a version constraint in `modules.dependencies` (or be added with `xiron module add`) so the Resolver has a deliberate version range; a package import alone never means `latest`.

The old top-level `builtins` configuration name is replaced by `permissions`. Built-in operations remain part of Xiron's built-in capability catalog; `permissions` describes the access the project grants those host operations, rather than treating the operations themselves as configuration entities. Resource ceilings such as default timeout and worker limits belong under `runtime`, not `permissions`.

The build pipeline restores declared dependencies from the exact lock before Assembly compilation. Each dependency must have a matching lock entry whose exact version satisfies its declared constraint. Configure local package archives under `modules.registries`; project build currently supports local package registries and fails closed for unsupported remote sources.

From the project root, `xiron build` is the normal entry point. It discovers Assembly imports and local Modules, generates TypeScript schemas, builds required local Module targets, packages and verifies local artifacts, restores exact locked remote dependencies, generates Module facades and compiles all Assemblies. It preserves compatible existing lock selections; it does not silently upgrade to the newest Registry release. `xiron module add/install/build/pack/verify` remain available for explicit dependency management, publishing and debugging but are not mandatory steps in the project workflow. A Registry dependency still needs a declared version constraint in `modules.dependencies`; `xiron module add` is simply the CLI helper that writes that declaration/lock entry.

### 2.1.1 Explicit offline lock restoration

The current CLI exposes the first lockfile restore path as:

```sh
xiron module install --registry workspace=./modules-registry
```

The command reads `xiron.modules.lock` from the project root, resolves each locked archive only from the named local registry, verifies archive/manifest/Executor digests, and installs dependencies before dependants under `.xiron/modules`. Its verified archive cache is stored under `.xiron/module-cache`. Repeat `--registry name=path` for every local registry referenced by the lock. Remote lock sources fail explicitly; this command does not resolve, upgrade, or rewrite the lockfile. A custom lockfile can be selected with `--lock`.

### 2.2 One Module manifest, two serializations

`xiron.module.yaml` and `xiron.module.json` are **the same Module document**, not separate source and package manifests.

- They use the same `apiVersion`, `kind`, field model and JSON Schema.
- YAML and JSON are alternate serializations of the same logical document.
- A Module root may contain exactly one of them. If both exist, loading fails with an ambiguity error.
- Both normalize to one canonical in-memory Module model and one canonical manifest digest.
- `xiron module pack` does not invent a second `ModulePackage` document or schema. It resolves build outputs and artifact records in the same Module manifest model, then writes the packaged serialization as `xiron.module.json`.
- A package archive contains that same Module manifest plus declared artifacts and optional provenance. Artifact records are populated with verified output paths, platform identities and digests.
- Source build configuration is authoring metadata. It is not executed during installation of a prebuilt package.

YAML is the default human-authored format. JSON is supported for generated tooling and authors who prefer JSON. A Module must not contain both forms.

### 2.3 Executor configuration overlay

A Module manifest is sufficient to describe every Executor. An Executor may optionally contain its own `xiron.executor.yaml` or `xiron.executor.json` file at the root of its declared `source` directory. The path is resolved from the Module root and must remain inside it.

The Module's nested `executors.<id>` object provides defaults. The optional standalone Executor document has `kind: executor` and overrides only the matching Executor's implementation configuration.

Allowed override areas:

- Build command, arguments, working directory and build environment.
- Prebuilt/source artifact declarations and output paths.
- Runtime backend and transport.
- Entrypoint, interpreter and launcher arguments.
- Platform targets and artifact paths.
- Declared runtime environment requirements.

The overlay must not change Module identity/version, dependencies, Exports, Export schemas, Export-to-Executor routing or operation IDs.

Precedence and merge rules:

1. Load and validate the Module manifest.
2. Load the optional Executor document for the same Executor ID.
3. Reject an overlay whose identity does not match the containing Module and Executor.
4. Recursively merge objects by key.
5. Arrays replace the inherited array; they are not concatenated.
6. A missing field inherits. An explicit `null` is not a deletion operator; reject it unless the field's schema explicitly permits null.
7. Validate the effective merged Executor configuration against the same versioned schema.
8. Freeze the effective configuration into the packaged Module manifest.

The packager and Xiron Engine consume the effective configuration. Xiron Engine does not search for and merge authoring overlays at execution time.

Example Executor overlay:

```yaml
apiVersion: xiron/executor/v1
kind: executor

metadata:
  module: "@acme/release-automation"
  executor: workspace-check

launcher:
  command: /bin/sh
  args: ["{entrypoint}"]
```

The metadata binds the overlay to exactly one Module and Executor. The launcher override changes only how that Executor is started; it does not change any Export contract.

## 3. Module manifest

The Module manifest is the portable source of truth for identity, dependencies, Exports, schemas, Executor definitions and artifact targets.

A typical TypeScript Module can keep its contract concise:

```yaml
apiVersion: xiron/module/v1
kind: module

metadata:
  name: "@acme/release-automation"
  version: "1.0.0"
  description: "Release validation and deployment simulation"

# One source file contains ordinary exported TypeScript interfaces/type aliases.
types: ./contracts.ts

# Used when an Export does not override its Executor.
defaultExecutor: release-core

exports:
  validateRelease:
    input: ValidateReleaseParams
    output: ValidateReleaseResult
  aggregateArtifacts:
    input: AggregateArtifactsParams
    output: AggregateArtifactsResult
    executor: release-aggregate

executors:
  release-core:
    source: executors/release-core
    build:
      command: go
      args: ["build", "-trimpath", "-o", "{out}/release-core", "./cmd/executor"]
      workingDirectory: .
    artifact: dist/release-core

  release-aggregate:
    source: executors/release-aggregate
    build:
      command: cargo
      args: ["build", "--release", "--target", "wasm32-wasip1"]
      workingDirectory: .
    artifact: target/wasm32-wasip1/release/release_aggregate.wasm
```

This is the proposed V1 authoring shape, not a claim that the parser or runtime already implements these fields.

The common case is one Executor and several Exports: omit `defaultExecutor` and every Export's `executor`; Xiron assigns the only Executor automatically. With multiple Executors, set `defaultExecutor` once and override only Exports routed elsewhere. An Export's operation name defaults to its public Export name; an explicit `operation` is an advanced override, not a required duplicate field.

When `types` is present, `input` and `output` are exported type names from that file. Non-TypeScript Modules may put ordinary JSON Schema objects in those fields or use local schema references. This avoids repeating a nested `typescript: { source, export }` object for every Export.

### 3.1 Export rules

Each Export has a stable Module-local public name and exactly one input and output contract. Its Executor defaults to the Module's only Executor, or to `defaultExecutor` when the Module contains several. An Export may override that default with `executor`. Its operation ID defaults to its Export name; an explicit `operation` is available only when an implementation must use a different handler name.

Export names are case-sensitive identifiers that begin with an ASCII letter and may contain subsequent letters, digits, hyphens, underscores or dots. Preserve the declared spelling in Assembly imports, CLI selection and operation-name defaults; do not normalize case.

The Export name is the public Assembly/CLI-facing contract. It is the value imported by TypeScript Assemblies and the selector used by direct invocation. Users do not repeat an Executor ID or operation ID on every Export in the common case.

Export contract authoring has two unambiguous forms:

- When Module-level `types` points to a TypeScript source file, `input` and `output` are exported type symbol names (strings). The TypeScript compiler adapter resolves them from that source and its imports/re-exports.
- Without a Module-level TypeScript `types` source, `input` and `output` are ordinary JSON Schema objects. A schema may use `$ref` to a local packaged schema resource; remote references are rejected.

A scalar symbol name is not interpreted as a schema path. A schema object is never interpreted as a TypeScript symbol. This keeps the manifest easy to read and avoids a per-Export nested authoring DSL.

The Export input and output contracts describe JSON values. At invocation time, the input value is carried as protocol params; invocation-specific metadata (execution IDs, deadlines, attempt IDs, correlation IDs and resume data) belongs to the protocol envelope, not the business input schema.

### 3.2 Executor rules

Each Executor declaration identifies its source or prebuilt artifact, optional build recipe, artifact output, launcher when required, platform targets and declared runtime environment requirements.

Users do not normally declare `runtime.kind`, protocol version or transport. The Module builder classifies the produced artifact and records the resolved host metadata in the packaged Module and lock. Process is the default for native executables, managed applications and launched scripts; a WASI target/artifact is classified as WASM. Classification uses the build target and artifact format, not a source-language guess or file-extension-only heuristic. All V1 Executors use the same semantic protocol. One-shot JSON is the default transport.

A script or prebuilt binary may be packaged without compiling. A Module must declare the actual artifact path and any required launcher/interpreter; Xiron must not guess a missing artifact or invent a build command. Advanced Executor overlays may select a non-default worker mode, but application code must not detect or branch on the selected host kind or transport.

## 4. JSON Schema is the cross-language contract

JSON Schema Draft 2020-12 is the authoritative, language-neutral representation for every Export's input and output contracts. The Module does not define one schema for TypeScript, another for Go and a third for the Executor. Every layer consumes the same normalized JSON Schema documents.

This is deliberate: the wire protocol carries JSON values, so JSON Schema validates the actual wire representation without requiring the Executor to share a programming language or Xiron SDK.

### 4.1 Keep schemas straightforward to author

For non-TypeScript Module authors, write ordinary JSON Schema inline in the Module manifest or reference a local schema file. The common case should require only familiar keywords: `type`, `properties`, `required`, `additionalProperties`, `items`, `enum`, `minimum`, `maximum`, `minLength`, `maxLength` and `pattern`.

```yaml
input:
  type: object
  properties:
    customerId:
      type: string
      minLength: 1
  required: [customerId]
  additionalProperties: false
output:
  type: object
  properties:
    valid:
      type: boolean
    customerId:
      type: string
  required: [valid, customerId]
  additionalProperties: false
```

This is standard JSON Schema, not a Xiron-specific schema DSL. For larger contracts, use a local JSON Schema file and a local `$ref`. References must resolve inside the Module package; runtime validation must never fetch arbitrary remote schemas.

### 4.2 TypeScript types generate JSON Schema at build time

A TypeScript Module author may define ordinary exported interfaces or type aliases and reference them from the Module contract declaration. Xiron's TypeScript build adapter uses the TypeScript Program and TypeChecker to resolve those declarations and emit JSON Schema Draft 2020-12.

```ts
// contracts.ts — ordinary TypeScript; no Xiron schema DSL is required.
export interface ValidateReleaseParams {
  document: string;
}

export interface ValidateReleaseResult {
  releaseId: string;
  version: string;
  passed: boolean;
}
```

```yaml
# xiron.module.yaml
types: ./contracts.ts

exports:
  validateRelease:
    input: ValidateReleaseParams
    output: ValidateReleaseResult
```

The type names are resolved from the single Module-level `types` source. The Module build resolves imports/re-exports, generates Draft 2020-12 JSON Schema, validates and normalizes it, then packages the resulting schema. Xiron Engine and all language adapters consume that generated schema. A non-TypeScript Module uses inline JSON Schema or a local schema reference in the same `input`/`output` positions.

TypeScript interfaces and type aliases are erased at runtime. Generation is a build-time compiler operation, not runtime reflection and not a JavaScript import of the Executor.

#### Importing a Module Export from a TypeScript Assembly

Assembly authors use an ordinary scoped package import:

```ts
import { validateRelease } from "@acme/release-automation";

const validate = Capability("validateRelease")
  .implementation(validateRelease);
```

That import resolves to a generated, lockfile-backed **Module facade**, not to the Go/Rust/.NET/script/WASM implementation. The facade is generated under `.xiron/generated/modules/@scope/name/` and contains:

- `index.d.ts`: static input/output types for every public Export, derived from the generated JSON Schemas and the source TypeScript types where available.
- `index.js`: declarative Export descriptors containing the Module identity, Export name, schema fingerprints and exact Executor/operation reference.

The facade contains no native binaries, does not spawn an Executor and does not run business implementation code. It gives the Assembly compiler a typed reference to the public Export. The compiler serializes that reference into canonical Assembly IR, including the Module/Export identity and stable route. At execution time, Xiron Engine uses the build/lock records to select the exact installed Module manifest and Executor artifact digest, then dispatches the Export operation through the resolved host adapter.

The TypeScript Program/TypeChecker and the Jiti Assembly loader must use the same lockfile-backed Module resolver so type-checking and `xiron build` agree on the same Module version. Xiron must not write into user-owned `node_modules`, replace `package.json` or overwrite `tsconfig.json`. Editor support must be provided through a supported TypeScript language-service integration or a generated configuration overlay; raw `tsc` without that resolver is not assumed to discover generated Module specifiers.

The TypeScript adapter must use a TypeScript Program/TypeChecker, resolve imports/re-exports, require `strictNullChecks`, support JSON-compatible primitives, literals, objects, optional properties, arrays, tuples (via `prefixItems`), records, unions (via `anyOf`), supported intersections (via `allOf`), enums and recursive named types through local `$defs`/`$ref`, and produce deterministic schemas with source diagnostics. An optional property is omitted from `required`; a property whose type includes null also admits JSON null. Generated object contracts default to `additionalProperties: false`; a TypeScript index signature explicitly opens the object and generates schema-valued `additionalProperties`.

Do not silently widen unsupported types. Require explicit JSON Schema for `any`, `unknown`, `undefined`, `bigint`, `symbol`, functions, methods, arbitrary class instances, unsupported generic constructs or values without an unambiguous JSON representation. `Date` requires an explicit JSON representation and format policy.

Pin and isolate the TypeScript compiler adapter. Compiler API types must not leak into the Module model, canonical Assembly IR or Xiron Engine

#### TypeSchemaCompiler boundary

The build system consumes a narrow, language-neutral interface. This is a proposed V1 package boundary pending ADR-006 approval; it is not a claim that the implementation already exists.

```ts
interface TypeSchemaCompiler {
  compile(request: TypeSchemaCompileRequest): Promise<TypeSchemaCompileResult>;
}

interface TypeSchemaCompileRequest {
  sourceFile: string;       // Module-root-relative source path
  exportName: string;       // exported type/interface symbol
  tsconfigFile?: string;    // Module-root-relative; defaults to the Module's tsconfig
}

interface TypeSchemaCompileResult {
  schema: JsonSchemaDocument;
  diagnostics: TypeSchemaDiagnostic[];
}

interface TypeSchemaDiagnostic {
  code: string;             // stable machine-readable diagnostic code
  severity: "error" | "warning";
  message: string;
  file?: string;            // Module-root-relative source path
  line?: number;            // 1-based
  column?: number;          // 1-based
}
```

The request contains paths and symbol names, not TypeScript AST nodes, `ts.Type`, `ts.Symbol`, compiler hosts or `Program` instances. The result contains plain JSON-compatible schema data and stable diagnostics only. The compiler adapter owns TypeScript program creation, module resolution, type checking, generic instantiation, recursion tracking and source-location mapping.

The adapter must enforce Module-root path confinement for the source file, tsconfig, imports and re-exports. It must reject unresolved or ambiguous exports, compiler errors, unsupported compiler options that affect type meaning, and configurations without `strictNullChecks`. It must not execute source files or load runtime values from the Module.

Schema output must be deterministic for identical source bytes, resolved dependency bytes, pinned TypeScript version and effective compiler options. The build record must retain those inputs (including the compiler adapter/version) so a changed compiler or dependency cannot silently reuse an old generated schema. Diagnostics are sorted by normalized file path, line, column and stable code before presentation.

The Module builder is the consumer of this interface. The TypeScript Assembly SDK may consume the same generated schema artifacts and type metadata, but neither it nor Xiron Engine may depend on the adapter's TypeScript compiler implementation. A compiler upgrade is an explicit toolchain change requiring regenerated-schema diffs and conformance tests.

### 4.3 Optional TypeScript schema builders

Schema builders are optional.

- If a TypeScript author defines an interface/type, the build adapter generates the schema automatically; they do not also write a builder for the same contract.
- Builders remain useful for Assembly/composite Capability contracts that do not originate from a Module Export.
- Builders may provide explicit runtime refinements or custom validation messages.
- A builder used to refine an Export-backed Capability must be checked against the inherited contract. It cannot change field types, widen accepted inputs, weaken result guarantees or silently add/remove required fields.
- A type-only declaration without a build-time schema artifact is not sufficient for runtime validation.

A leaf Capability bound with `.implementation(moduleExport)` inherits the generated TypeScript type and exact JSON Schema from that Export. It does not repeat either.

### 4.4 V1 JSON Schema profile and validation semantics

All validators implement the same approved Draft 2020-12 profile. The profile is intentionally narrower than every feature permitted by the full specification; this makes behavior predictable across Go, TypeScript, .NET, WASM hosts and SDK-free Executors.

**Dialect and loading**

- Standalone schema documents declare `$schema: "https://json-schema.org/draft/2020-12/schema"`.
- Inline Export schemas use the Module's declared Draft 2020-12 dialect.
- Reject unknown dialects and unsupported vocabularies.
- Resolve `$ref` only against packaged local schema resources. Reject network URLs, traversal, references outside the Module root and unresolved references.
- Resolve and validate references during Module build/pack. Runtime validation uses the frozen schema set.
- Reject duplicate or conflicting schema resource identifiers.

**Core validation keyword profile**

| Area | Supported V1 keywords | Semantics |
|---|---|---|
| Schema identity/references | $schema, $id, $defs, $ref | Fixed Draft 2020-12 dialect; package-local IDs and references only. |
| Types and values | type, enum, const | JSON types only; type arrays may include null. |
| Objects | properties, required, additionalProperties, minProperties, maxProperties | Closed objects are recommended; generated TypeScript object contracts default to additionalProperties: false. An index signature/record explicitly enables additional values. |
| Arrays | items, prefixItems, minItems, maxItems, uniqueItems | prefixItems models tuples; items validates remaining array elements. |
| Strings | minLength, maxLength, pattern, format | Pattern uses ECMA-262. V1 format is annotation-only and does not reject an instance. |
| Numbers | minimum, maximum, exclusiveMinimum, exclusiveMaximum, multipleOf | JSON numeric semantics; integer means mathematically integral. |
| Composition | allOf, anyOf, oneOf, not | Must follow Draft 2020-12 validation semantics exactly. |
| Annotations | title, description, default, examples, deprecated, readOnly, writeOnly | Metadata only. Validation does not insert defaults or coerce values. |

The V1 profile rejects unsupported validation keywords rather than silently ignoring them. In particular, V1 does not accept patternProperties, propertyNames, dependentRequired, dependentSchemas, contains, minContains, maxContains, conditional schemas (if/then/else), content validation keywords, custom vocabularies or unknown custom keywords. A future profile may add them only with cross-validator fixtures and a profile-version change.

- properties validates present object members; only required makes a member mandatory.
- A required property may still be nullable if its schema permits null. An omitted property is optional; null is a value. These are independent.
- To permit null, use type: [string, "null"] or anyOf. There is no special nullable: true keyword.
- additionalProperties: false rejects undeclared members. For a map, use a schema-valued additionalProperties, such as additionalProperties: { type: string }.
- Arrays validate each item. Tuple positions use prefixItems; items controls remaining positions. Set items: false when a fixed-length tuple is intended.
- Validation never inserts defaults, coerces types, strips unknown properties or mutates the input.
- Duplicate object keys in incoming JSON are rejected by the protocol decoder before schema validation; validators must not choose first-wins/last-wins behavior differently.
- JSON numbers must be finite. Decoders reject NaN and infinities, which are not valid JSON values.
- format is annotation-only in V1. A future format-assertion profile must list exact formats and shared test vectors; individual validators may not enable extra formats independently.
- Regular expressions follow ECMA-262. A pattern unsupported by the implementation is a schema-compilation error, not a silent semantic downgrade.
- Unknown keywords and unsupported vocabularies are schema-compilation errors.

**Canonicalization and identity**

- Normalize schemas using RFC 8785 JSON Canonicalization Scheme after resolving local references and applying approved normalization.
- Preserve semantically meaningful arrays such as `required`, `enum` and combinator arrays unless the profile explicitly defines ordering for a keyword.
- A schema fingerprint is SHA-256 over canonical schema bytes with dialect/profile version domain separation.
- Input and output contracts have separate fingerprints.
- Fingerprints identify contracts; they do not replace instance validation.

**Validation locations**

- Module build validates syntax, references, profile compliance and generated-schema determinism.
- Packaging verifies every Export has exactly one input and output contract and includes all referenced schema resources.
- Assembly compilation uses schemas for static compatibility checks where possible.
- Xiron Engine validates invocation params against the Export input schema before dispatch and validates successful results against the Export output schema before exposing them downstream.
- Executor-side validation is optional. Any conforming Draft 2020-12 validator may be used; no Xiron SDK is required.
- Protocol adapters validate envelopes and operation identity independently of business-schema validation.

**Conformance requirements**

Maintain one shared valid/invalid instance corpus and run it against every first-party validator and adapter. Cover optional-vs-nullable, required fields, additional properties, numeric boundaries, Unicode, regex, recursive refs, combinators, formats, defaults, duplicate keys and malformed JSON. Cross-language parity is a release gate.

## 5. Executor independence and SDK optionality

An Executor is an ordinary program implementing a documented protocol. **Installing a Xiron SDK is never a prerequisite for a valid Executor.**

The SDK is optional infrastructure for protocol helpers, generated contracts, lifecycle abstractions or persistent gRPC server plumbing. The protocol and artifact contract must remain implementable using standard language/runtime facilities.

A valid SDK-free Executor may be a compiled native binary, a script such as `.sh`, Python, Ruby or PowerShell, a managed application, or a WASM module using a supported WASI target.

### 5.1 Semantic protocol and transport

The semantic protocol is fixed for V1 as `xiron/executor/v1`; it is not a per-Executor setting. The default transport is one-shot JSON over stdin/stdout. Neither value needs to appear in an ordinary Module manifest. The packager records the resolved artifact/host metadata, while Xiron Engine selects the corresponding adapter. Persistent gRPC remains an advanced process-worker mode and is selected by the Executor host integration, not by business handlers inspecting environment variables.

| `runtime.kind` | `transport` | Lifecycle | V1 |
|---|---|---|---|
| `process` | `stdio-json` | One process, one request, one response, exit | Required |
| `process` | `grpc` | Persistent initialized worker; multiple requests | Optional advanced mode |
| `wasm` | `stdio-json` | Fresh WASI instance per request; compiled module may be cached | Required |
| `wasm` | `grpc` | Requires a WASI networking/host interface not provided by the current backend | Not required |

JSON and gRPC implement the same operation identity, params/results, structured errors, deadline, cancellation and invocation semantics.

### 5.2 One-shot JSON protocol

The process adapter starts a fresh process for one invocation, writes exactly one UTF-8 JSON request to stdin, closes stdin, reads exactly one JSON response from stdout, captures stderr separately, checks exit status and terminates the process.

Request:

```json
{
  "protocol": "xiron/executor/v1",
  "requestId": "req-123",
  "module": {
    "id": "@acme/release-automation",
    "version": "1.0.0",
    "manifestDigest": "sha256:<module-manifest-digest>"
  },
  "executor": {
    "id": "release-core",
    "artifactDigest": "sha256:<executor-artifact-digest>"
  },
  "operation": "release.validate",
  "invocation": {
    "id": "inv-456",
    "attemptId": "attempt-1",
    "deliveryId": "delivery-789"
  },
  "params": { "document": "release descriptor fixture" }
}
```

Success:

```json
{
  "protocol": "xiron/executor/v1",
  "requestId": "req-123",
  "result": { "releaseId": "rel-42", "version": "1.2.0", "passed": true }
}
```

Error:

```json
{
  "protocol": "xiron/executor/v1",
  "requestId": "req-123",
  "error": {
    "code": "RELEASE_INVALID",
    "message": "The release descriptor is invalid",
    "retryable": false
  }
}
```

Rules:

- Exactly one request and one response per process invocation.
- Stdout is protocol-only. Non-protocol output makes the response invalid.
- Diagnostics and logs go to stderr.
- A response contains exactly one of `result` or `error`.
- The response request ID matches the request.
- The operation defaults to the public Export name. An Executor with several Exports dispatches by that operation name; an SDK may register handlers by name so application code contains no protocol parser or transport switch.
- The V1 SDK/host adapter owns protocol decoding, version checks, identity checks, request correlation, transport selection and response encoding. Business handlers receive typed input and return typed output; they do not inspect `runtime.kind`, protocol versions or reserved Xiron environment variables.
- A plain SDK-free program needs only the documented JSON stdin/stdout contract. It does not need a Xiron package, a protocol-version switch or a runtime-kind check. It reads the operation and params, returns a result or structured error, and writes diagnostics to stderr.
- Xiron Engine validates invocation params against the Export input schema and successful results against the Export output schema.
- Malformed JSON, missing/multiple responses, mismatched IDs, oversized I/O, timeout and abnormal exit have stable errors.
- A controlled application error is returned in the JSON envelope. Process exit status reports process/protocol failure; exact exit-code rules belong in protocol conformance tests.

The same executable can be tested locally by piping a request to stdin. Xiron need not be installed on the Executor author's machine.

### 5.3 Persistent gRPC process workers

Persistent gRPC is an optional higher-throughput process transport. The Executor starts a server and remains alive across invocations. Xiron Engine starts and supervises the process, performs protocol negotiation/readiness, routes multiple named operations and manages worker health and shutdown.

The host adapter owns startup identity and feature negotiation, exact Module/Executor/artifact identity, readiness/health, invocation identity, deadlines/cancellation, structured results/errors/suspension, concurrency/backpressure and graceful shutdown. Application handlers register business operations; they do not inspect a socket environment variable or choose between JSON and gRPC. The official SDK hides this lifecycle behind one server/serve API. A raw gRPC implementation remains possible for advanced users, but it is not the expected path for ordinary Executors.

A shell script is suitable for one-shot execution, not as the default persistent server; it may delegate to a long-running application that implements the service.

The legacy gRPC service is not silently reinterpreted as V1. Preserve a compatibility adapter for installed legacy artifacts during migration.

### 5.4 WASM Executors

V1 WASM Executors use the same semantic protocol and JSON request/response shape through WASI stdin/stdout. Xiron Engine compiles and caches the WASM module, instantiates it for an invocation, supplies stdin, captures stdout/stderr and validates the response.

The current WASI Preview 1 backend does not provide persistent gRPC. Do not claim WASM persistent workers or host networking unless a future runtime/host interface explicitly implements and tests them.

WASM artifact identity includes the target and WASI ABI/profile. A generic `wasm32-wasi` label alone is insufficient when multiple ABI generations or host capabilities exist. A WASM artifact may be portable across host operating systems when their runtime supports its declared ABI/imports; it is not automatically compatible with every WASM runtime.

### 5.5 Script and interpreter Executors

A script is an Executor artifact. The Module declares its launcher explicitly:

```yaml
artifact: executors/workspace-check/workspace-check.sh
launcher:
  command: /bin/sh
  args: ["{artifact}"]
```

The launcher schema is a V1 contract item. It supports an interpreter plus arguments, resolves paths relative to the installed Executor root and avoids shell-string interpolation by default.

A POSIX `.sh` Executor is not Windows-portable merely because its source is packaged. It requires a supported POSIX shell on the target host. A Windows-specific script or native implementation may be a separate platform artifact.

Scripts may depend on external tools. Declare those dependencies and validate availability at runtime with an actionable error. Xiron must not silently bundle host utilities or assume `jq`, Python, PowerShell or another interpreter exists.

## 6. Build, artifacts and platform selection

Build instructions are Module authoring metadata. A consumer installing a prebuilt Registry package does not execute the Module's build command.

### 6.1 Build modes

Support three ways to provide an Executor artifact:

1. **Xiron-managed build:** `xiron module build <path>` executes the declared build command.
2. **Manual build:** the developer runs the language toolchain and writes to the declared artifact output path.
3. **Build-free artifact:** the artifact is already present or is a script copied into the package; no compiler command is required.

All three converge on the same artifact verification and packaging contract.

Use command plus argument array, not an implicit shell command string. Resolve working directories relative to the Module or Executor root. The only substitutions are documented, typed placeholders such as {moduleRoot}, {executorRoot}, {out} and {target}; do not perform arbitrary shell interpolation. Validate source/output paths remain inside allowed roots. Build execution is explicit; build scripts, compiler plugins and package hooks are arbitrary code.

### 6.2 Platform artifact records

A Module can package multiple targets for one Executor:

- Native process artifacts are selected by OS, architecture and ABI/runtime requirements.
- WASM artifacts are selected by WASM target, WASI ABI and declared imports/capabilities.
- Script artifacts are selected by host OS and declared interpreter/runtime availability.
- Managed applications declare whether they require an installed runtime or include a self-contained deployment.

The package may contain several platform artifacts, but Xiron Engine selects one compatible artifact deterministically. It fails with a precise unsupported-platform error rather than choosing a close but incompatible artifact.

Each artifact record contains a normalized relative path, target identity, byte/tree digest, executable mode where applicable and required runtime/launcher metadata. The canonical Executor tree digest includes normalized paths, file types, executable permissions and bytes. Archive, Module manifest, schema and Executor artifact/tree digests are distinct identities.

### 6.3 Build reproducibility and safety

Build and runtime environments are separate. Build commands receive only an explicit allowlisted environment plus documented toolchain variables. Record toolchain identity and relevant inputs where available. Never embed credentials, machine-specific absolute paths or temporary paths in packages. Never execute build commands when installing a remote prebuilt package. Apply build time, output size, disk and process limits where enforceable; do not imply sandboxing merely because a command has a controlled working directory. Package only declared outputs and required sidecar files.

## 7. Executor environment variables and secrets

| Class | Purpose | Source |
|---|---|---|
| Build environment | Compiler/toolchain configuration such as `CGO_ENABLED`, target triples and build flags | Explicit Module build configuration and local build allowlist |
| Executor application environment | Application settings such as API endpoints and database connection configuration | Deployment/project runtime configuration and secret provider |
| Xiron-reserved environment | Protocol metadata, invocation/runtime identity and host-provided paths | Injected by Xiron Engine; reserved namespace |

V1 reserved variables use the `XIRON_EXECUTOR_*` namespace. Final names and required/optional status belong in the protocol contract. Categories include protocol version, Module identity/version, Executor identity, artifact digest, runtime kind, readiness/socket paths and generation identity.

Do not pass invocation-specific params, operation IDs or request payloads through environment variables. They belong in protocol messages. User-provided variables cannot overwrite reserved names.

The Module may declare required/optional application environment variable names, descriptions and sensitivity, but never their values. Runtime configuration supplies ordinary values; secrets are injected from a secret provider or deployment environment. Secret values must not appear in manifests, lockfiles, archives, build logs, diagnostics or errors.

Xiron Engine constructs a clean, explicit child environment. Ambient daemon secrets are not inherited by default. The allowlist is consistent for one-shot JSON and persistent gRPC processes. WASM receives only environment values explicitly allowed by its host configuration.

Standalone execution uses the environment supplied by the user's shell. Xiron-reserved variables are not required for SDK-free one-shot execution unless a selected transport explicitly needs them.

## 8. Package, registry and installation lifecycle

The Module archive contains one `xiron.module.json` manifest, all declared platform artifacts, generated schema documents and optional provenance. It does not contain secrets, local build caches or duplicate source/package manifests.

Responsibilities are isolated:

- Registry discovers versions and returns immutable metadata/bytes.
- Resolver selects versions and the transitive dependency graph.
- Installer verifies and materializes exact immutable content.
- Store owns content-addressed objects, catalog references and generation pins.
- Module builder runs explicitly requested local builds.
- Packager creates and verifies the archive.
- Xiron Engine consumes exact installed artifact digests; it does not resolve floating versions or fetch packages during execution.

`xiron.modules.lock` records exact Module and Executor artifact identities needed by a project. Build and run use the lock, not a new version resolution.

A Registry install consumes prebuilt artifacts. A local source Module is built automatically as part of the project's `xiron build` when it is discovered and required by an Assembly. The build orchestrator builds declared local targets, generates schemas, packages and verifies local Modules, resolves missing project dependencies, installs exact locked content, generates TypeScript facades and compiles Assemblies. It must never require remote consumers to have the Module author's compiler toolchain.

A missing lock entry may be resolved from the declared constraint and written to the lock during the first project build. Existing lock selections that still satisfy their declared constraints are preserved; the build does not silently upgrade them because a Registry has a newer version. Explicit `module update` remains the version-refresh operation.

## 9. CLI contract

Assembly execution remains:

```bash
xiron run
xiron run release-gate
```

Direct Module Export invocation is project-independent:

```bash
xiron run -m @acme/release-automation -e validateRelease \\
  --params-file ./fixtures/validate.json --json
```

- `-m, --module` selects the installed Module.
- `-e, --export` selects the public Export within that Module.
- `--params-file` or `--params` supplies the JSON params value.
- `--json` emits machine-readable output.

**Do not use `-e` to select an Executor.** An Executor may implement several Exports, and the Export supplies the public input/output contract and operation route. The CLI resolves the Export to the exact Executor from the installed Module.

Direct invocation uses exact verified installed digests and never downloads, resolves or installs implicitly. The old `-c/--executor` selector is deprecated and should have a migration diagnostic, not be silently reinterpreted.

The normal project workflow is deliberately one command:

```bash
# From the project root: resolve required Modules, build local Modules,
# generate schemas/facades, verify artifacts and compile all Assemblies.
xiron build

# Run the default Assembly or choose one by name.
xiron run
xiron run release-gate
```

Project dependencies can be declared directly in `xiron.config.yaml`; local Module sources are discovered through `modules.localModules` (and the conventional `./modules` directory when present). An Assembly's standard TypeScript import also identifies the Module it uses. Users do not have to run `module add` or `module install` merely to make a newly declared dependency available to a project.

The lower-level commands remain available for Module authors, CI packaging pipelines, release automation and focused debugging:

```bash
xiron module build ./modules/release-automation
xiron module pack ./modules/release-automation --out ./dist
xiron module verify ./dist/release-automation.xiron-module.tar.gz
xiron module install --global ./modules/release-automation
xiron module add @acme/release-automation@^1.0.0
xiron module install
```

`xiron module build` builds declared local targets; `module pack` packages already-built artifacts; `module verify` checks a source Module or archive; `module install` restores exact lock entries or explicitly installs globally. These are useful lifecycle commands, not mandatory steps in the normal project workflow. Installing a prebuilt package never executes its build recipes.

## 10. Isolation and public API boundaries

Isolation is a V1 architectural requirement. Each subsystem owns one cohesive responsibility, its data model and validation. Other subsystems access it through a documented public interface.

| Subsystem | Owns | Public interface responsibility |
|---|---|---|
| Document codecs/loaders | YAML/JSON parsing, version/kind dispatch | Decode/encode documents and report source diagnostics |
| Canonical domain models | Validated Module, Executor, Export and Assembly types | Stable typed models; no parser-specific types leak |
| Schema compiler | TypeScript type-to-JSON-Schema generation | `TypeSchemaCompiler`; compiler-specific adapter isolated |
| Schema validator | Draft 2020-12 profile, reference resolution, instance validation | One validator interface and conformance suite |
| Assembly compiler | Source adapters, canonical IR, DAG validation | Language-neutral compile/validate API |
| Module builder | Build graph, toolchain invocation, output verification | Build request/result API; no Registry or runtime dependency |
| Packager | Canonical manifest and archive creation | Deterministic package API |
| Registry | Candidate discovery and package retrieval | Registry interface; no SemVer selection policy |
| Resolver | SemVer and dependency graph selection | Resolve requirements against Registry interface |
| Installer | Verification and atomic materialization | Install exact immutable package/artifact identity |
| Store | CAS, references, generation pins and GC reachability | Store API; no direct filesystem access from consumers |
| Executor Runtime | Host lifecycle, platform selection and supervision | Executor Runtime interface |
| Transport adapters | JSON stdio and gRPC wire handling | Protocol transport interface; no business policy |
| CLI | Argument parsing and orchestration | Calls subsystem public APIs; no duplicated domain logic |

Minimum public interface responsibilities:

| Interface boundary | Required operations (conceptual, not frozen language-specific signatures) |
|---|---|
| Document codec | Decode a versioned document into a canonical model; encode the canonical model into a selected serialization; return source diagnostics. |
| TypeSchemaCompiler | Resolve a source-language type reference; emit normalized JSON Schema and source diagnostics; report unsupported constructs. |
| SchemaValidator | Compile/validate a schema against the V1 profile; validate an instance; return stable keyword/path diagnostics. |
| AssemblyCompiler | Compile a source-independent Assembly model to canonical IR; validate graph references, scopes and type compatibility. |
| ModuleBuilder | Resolve local build inputs; execute explicitly authorized build targets; report outputs and toolchain metadata. |
| Packager | Create a deterministic archive; inspect and verify an existing archive without executing build instructions. |
| Registry | List immutable version candidates; fetch exact package metadata/bytes by identity. |
| Resolver | Resolve direct/transitive requirements into an exact immutable install plan using Registry and lock inputs. |
| Installer | Verify and atomically materialize an exact package/artifact identity. |
| Store | Read/write verified content by digest; manage references and generation pins; plan safe collection. |
| ExecutorRuntime | Select a compatible artifact; start/lease an instance; invoke an operation; health-check and stop/release it. |
| Transport adapter | Perform protocol handshake; send an invocation; receive result/error/suspension; propagate cancellation and shutdown. |

These operations define the public boundary without prescribing one concrete Go interface or TypeScript API prematurely. Each implementation may expose language-appropriate method signatures while preserving the same responsibility and error semantics.

Rules:

1. Do not combine unrelated subsystem responsibilities in one package merely to reduce file count.
2. Keep implementation types private. Export only interfaces and stable models required by callers or supported extensions.
3. Avoid an interface for every helper. Create public interfaces at real package, process, plugin or extension boundaries.
4. One authoritative implementation owns manifest decoding, path normalization, SemVer parsing, schema validation, canonicalization, digest calculation, protocol encoding and environment construction.
5. No circular package dependencies. Lower-level contracts must not import CLI, Registry, Xiron Engine orchestration or language-specific SDK implementation packages.
6. Assembly compiler/IR must not import Registry, network, Installer, process-launch or WASM host code.
7. Xiron Engine must not import Module source build tooling or Registry clients.
8. TypeScript Compiler API types must not leak beyond the TypeScript schema compiler adapter.
9. Transport adapters must not duplicate business validation or implement retry policy.
10. Cross-layer calls use explicit request/result/error types; do not share mutable internal structs across package boundaries.
11. Public interfaces require contract tests and compatibility/versioning rules.
12. Adding another language, transport or hosting backend must not require rewriting Module contracts, Assembly IR or unrelated runtimes.

## 11. Security and failure semantics

Manifests, schemas, archives, build scripts, binaries and scripts are untrusted input. Digest verification establishes byte integrity relative to an expected digest; it does not prove publisher identity. Validate archive paths before extraction and reject traversal, absolute paths, duplicate normalized paths, symlink/reparse-point escapes and special files unless explicitly supported. Include executable mode in artifact-tree identity.

Bound request/response bytes, stderr capture, execution time, concurrency and resource usage. A measurement or sampling report is not an enforced quota. Process Executors are not automatically sandboxed. Apply OS-level isolation where supported and report the actual boundary. WASM isolation is bounded by host configuration and enforced limits; do not claim memory/output ceilings until enforced and tested.

Treat retries as at-least-once delivery. Executors performing external side effects use the stable idempotency/delivery identity. Keep secrets out of manifests, generated schemas, lockfiles, packages and logs. Preserve immutable generation pins and active execution references. Garbage collection is reachability-based and remains disabled on platforms where process/descendant lifetime cannot be proven safe.

## 12. Current implementation versus V1 target

The repository currently contains a legacy Executor implementation:

- Process hosting supports one-shot JSON and persistent gRPC worker paths.
- The Go legacy SDK can select JSON or gRPC behavior using its existing runtime environment.
- The .NET legacy SDK currently exposes the gRPC server path.
- WASM hosting uses WASI stdin/stdout with a fresh instance per execution and a reusable compiled-module cache.
- The legacy manifest and package model is not the new Module manifest.
- The current protobuf Execute request does not provide the complete Module/Executor/operation identity required by the proposed multi-operation contract.

These are migration inputs, not proof that the target V1 Module contract is implemented. Preserve legacy package/protocol compatibility where required and migrate explicitly.

## 13. V1 acceptance criteria

A release is not ready until:

- YAML and JSON Module manifests validate against the same schema and normalize to the same canonical model/digest.
- Both Module manifest files present together are rejected.
- Executor overlays merge deterministically and are validated after merge.
- A Module can package a native binary, a build-free script and a WASM artifact with correct platform/ABI identities.
- A Module can expose multiple operations through one process Executor.
- SDK-free one-shot JSON works from a terminal without Xiron installed.
- Persistent gRPC works with official SDKs and an independently implemented conformance Executor.
- WASM executes the same semantic JSON contract through the supported WASI ABI.
- TypeScript interfaces generate JSON Schema at build time and match runtime validation.
- The same JSON Schema conformance corpus passes across first-party validators.
- Required/optional/nullable semantics are tested and documented.
- Build/runtime environments are separate and secret values are not packaged or leaked.
- Direct invocation uses `xiron run -m MODULE -e EXPORT` and exact installed content.
- Package boundaries, public interfaces, dependency direction and absence of cycles are checked in CI.
- Full process/WASM, cross-platform artifact, security and migration acceptance suites pass.
