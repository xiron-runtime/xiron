# Xiron

![Xiron](https://raw.githubusercontent.com/xiron-runtime/.github/main/profile/assets/brand.svg)

**Xiron is an open-source framework for building and operating software systems from composable, executable capabilities.**

It gives developers a consistent way to define how software components work together, compile that composition into an execution plan, and run it through a managed runtime. The framework separates application design from the mechanisms used to execute each component, so systems can combine different languages and execution technologies without coupling their architecture to one implementation.

## What you can build with Xiron

Xiron is intended for applications whose behavior is best expressed as cooperating capabilities with explicit contracts and relationships. You can use it to build:

- **Backend services and API-driven applications** that coordinate domain operations, external services, and application logic.
- **AI-enabled applications and agent systems** that combine models, tools, APIs, and deterministic code behind well-defined capability contracts.
- **Business process automation and integrations** that connect systems, apply conditions, and coordinate multi-step operations.
- **Event-driven and long-running systems** that wait for signals or timers, resume work, and handle retries across execution boundaries.
- **Data processing and decision pipelines** that validate, transform, enrich, and route information through reusable components.
- **Internal platforms and developer tooling** that compose operational tasks and infrastructure capabilities into repeatable applications.

These are application categories, not predefined Xiron products. You define the capabilities and their contracts, describe how they compose, and let the Xiron runtime coordinate their execution. A capability can encapsulate a service call, a business rule, a model interaction, a data transformation, or another operation your system needs.

### Application patterns

The illustrations below show how the same composition model can support different application categories. They are examples, not packaged products or fixed templates.

#### Backend services and API-driven applications

![A service Assembly coordinates request validation, domain logic, and an external service behind explicit capability contracts.](./assets/readme/use-cases/backend-services.svg)

#### AI-enabled applications and agent systems

![An AI application Assembly composes a model capability with tool and deterministic policy capabilities.](./assets/readme/use-cases/ai-enabled-systems.svg)

#### Business process automation and integrations

![A guarded release process fans out validation checks and records approval only when the conditions pass.](./assets/readme/use-cases/business-automation.svg)

#### Event-driven and long-running systems

![A running execution waits for a signal or timer and resumes with a new attempt identity while preserving its logical operation identity.](./assets/readme/use-cases/event-driven-systems.svg)

#### Data processing and decision pipelines

![A data Assembly validates, transforms, enriches, and routes a record through typed capability boundaries.](./assets/readme/use-cases/data-pipelines.svg)

#### Internal platforms and developement tools

![An operator assembles repeatable operational tasks from Xiron built-in capabilities and receives a structured result.](./assets/readme/use-cases/internal-platforms.svg)

## What Xiron is

Xiron is both a **software composition framework** and an **execution runtime**.

The framework provides the model for describing a system:

- A **capability** is an executable unit with a defined input and output contract. It may be implemented as a native process, a WebAssembly module, an in-process built-in, or another implementation that follows the Executor protocol.
- An **assembly** declares the capabilities in a system and the relationships between them, including bindings and execution conditions. It describes composition rather than embedding the implementation of each capability.
- A **Executor** supplies the execution boundary for a capability. Xiron supports process and WebAssembly runtimes, alongside in-process built-ins, while keeping the assembly independent of those implementation details.

The Xiron project runtime executes a compiled assembly and coordinates the capability interactions. This makes Xiron a framework for building complete applications and systems, rather than a library limited to defining individual tasks.

Xiron is not limited to workflow automation. A workflow can be represented as an assembly, but the underlying model is broader: it is a way to compose executable software into larger systems through explicit contracts.

## How it works

![Xiron composition model: Executors provide independent execution and assembly composition, while the Xiron project runtime coordinates both.](./assets/readme/architecture-model.svg)

An assembly can be authored in any language that produces the canonical Xiron Assembly manifest. TypeScript and YAML are the first-class authoring surfaces today. Other authoring tools can integrate by emitting the same manifest.

At build time, Xiron compiles the manifest, resolves required external Executors to exact versions, and produces a stable execution plan. At run time, the project runtime executes that plan and returns the assembly result. The assembly interacts with capabilities through their contracts, while each Executor handles its own implementation technology.

Long-running execution can suspend on declared signal or timer waits and resume when a delivery arrives. Retries use a new attempt identity while preserving the logical operation identity. Xiron's durable execution model is at-least-once, so capabilities that perform side effects should use the logical operation and delivery identities to implement idempotency.

## Getting started

Start with the [Getting Started guide](./docs/GETTING_STARTED.md). It walks through building the CLI and runtime, configuring a project, registering assemblies, and executing them.

### Run a project

From a directory containing a `xiron.config.*` file, run:

```sh
xiron
```

The command builds and registers the project's declared assemblies, then starts the foreground project runtime. To build the assemblies without starting the runtime, use:

```sh
xiron build
```

## Documentation

- [Getting started](./docs/GETTING_STARTED.md)
- [Architecture](./docs/ARCHITECTURE.md)
- [Assemblies and Executors](./docs/MODULES.md)
- [Installation](./docs/INSTALLATION.md)
- [TypeScript Assembly SDK](./packages/assembly-sdks/typescript/README.md)
- [Go Executor SDK](./packages/executor-sdks/golang/README.md)
- [.NET Executor SDK](./packages/executor-sdks/dotnet/README.md)
- [CLI reference](./application/README.md)
- [Examples and reference projects](./examples/README.md)

## Project status

Xiron is under active development. The core framework model, authoring surfaces, compilation, Executor integration, and project execution are implemented and exercised through the repository's validation and reference projects. Public APIs and implementation details may continue to evolve between releases.

## License

[MIT License](./LICENSE)
