# dbuff

Double-buffered domain state with async command chains, streaming, and keyed task pools for tokio applications.

## Overview

**dbuff** provides a set of building blocks for managing async application state in tokio-based programs:

- **`SharedDomainData`** — An ArcSwap-backed double buffer. A write handle batches and applies updates, while readers access a snapshot without contention. Updates are coalesced to minimize cloning.
- **Commands & Chains** — Define `Command` implementations that produce output and wire them into composable execution chains with completion callbacks, error handling, and control flow.
- **Stream Consumers** — Spawn async stream consumers that feed items into domain state, with built-in debouncing, status tracking, and graceful abort.
- **`TaskPool`** — A keyed task pool that manages concurrent tokio tasks, automatically aborting previous tasks when a key is re-spawned. Status transitions are reported via callbacks.

## Example

```rust
use dbuff::{SharedDomainData, DomainWriteHandle};

#[derive(Clone, Default)]
struct State {
    value: i32,
}

let (write_handle, shared) = SharedDomainData::new(State::default());

// Spawn the write task
tokio::spawn(async move {
    write_handle.run().await;
});

// Apply updates through the shared handle
shared.update(|s: &mut State| s.value += 1);
```

See the [`examples/`](./examples) directory for more detailed usage.

## Feature Flags

| Feature       | Default | Description                        |
|---------------|---------|------------------------------------|
| `error-stack` | No      | Integration with the `error-stack` crate |

## License

Licensed under the [GNU Lesser General Public License v3.0 or later](./LICENSE).
