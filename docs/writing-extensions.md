# Writing gNode Extensions

gNode extensions are optional modules that add commands, Lua libraries, or
both to a running daemon. They are loaded from:

- `GNODE_EXT_<NAME>_PATH` env vars (unsigned, dev-only)
- `GNODE_EXT_DIR/<subdir>` (v1 build-staged / Lua extensions, signed, production)
- `GNODE_EXT_WORKER_DIR/<subdir>` (v2 out-of-process IPC workers via `ext_supervisor`, `gnode-ext-ipc-v1`, signed, production)

Signed extensions are verified at build time (`daemon/build.rs`), Lua load
time (`daemon/src/extensions/mod.rs::verify_extension_signature` /
`gnode-daemon verify-extension`), and v2 worker launch (`daemon/src/ext_supervisor.rs`)
against the versioned, rotatable `daemon/src/ext_author.rs::AUTHOR_KEYSET`
(primary Ed25519 key `key_id` `2ff9966fcad06b6d`, lifecycle
`Active`/`Deprecated`/`Revoked`) plus optional NIST FIPS 204 **ML-DSA-65**
companion signatures (`extension.pq.sig`, mandatory when
`GNODE_EXT_REQUIRE_PQ=true`).

This guide walks through:
- the extension layout (v1 build-staged & v2 out-of-process IPC worker),
- the `extension.yaml` schema,
- what the signature actually covers,
- how to sign with `scripts/geodineum-sign-extensions.sh` or `gnode-daemon sign-worker`,
- and zero-downtime key rotation via `AUTHOR_KEYSET` & `gnode-daemon pq-keygen`.

---

## 1. Extension repo layout

```
my-extension/
├── extension.yaml            # manifest (see §2)
├── extension.sig             # Ed25519 signature (produced by sign script / sign-worker)
├── extension.pq.sig          # optional NIST FIPS 204 ML-DSA-65 signature (mandatory when GNODE_EXT_REQUIRE_PQ=true)
├── src/
│   └── handlers/             # v1 build-staged Rust handlers (optional for pure-Lua or v2 workers)
│       ├── foo.rs            # Rust handler, provides `register()`
│       └── bar.rs
├── bin/                      # v2 out-of-process worker binary (e.g. gnode-cms-worker)
└── functions/
    └── gnode_foo.lua         # Lua library, FUNCTION LOAD'd on startup
```

`src/handlers/` is optional for pure-Lua or v2 out-of-process worker extensions.
`functions/` is optional for pure-Rust extensions.
`extension.yaml` is always required.

### Out-of-process v2 IPC workers (`ext_supervisor` / `gnode-ext-ipc-v1`)

Heavy or third-party-dependency extensions (such as `gNode-CMS` / `gnode-cms-worker`)
run out-of-process under `daemon/src/ext_supervisor.rs`:
- Verified binary bytes are staged into a daemon-owned `0700`/`0500` directory (eliminating TOCTOU) and launched under `/usr/bin/prlimit` with `env_clear()` (zero daemon credential leakage).
- Communication uses line-delimited JSON (`gnode-ext-ipc-v1`) over `stdin`/`stdout`, with host-mediated site-scoped `valkey_fcall` RPC so workers never hold raw ValKey credentials.
- Anti-shadowing prevents workers from overriding core commands, and hard timeouts + a per-extension circuit breaker isolate crashes or hangs from `gnode-daemon`.

---

## 2. `extension.yaml` schema

```yaml
# Required
name: foo                          # lowercase snake_case, [a-z_][a-z0-9_]*
display_name: Foo
version: "1.0.0"
description: >-
  One-paragraph summary of what Foo provides.

# Optional — declared Rust feature flag that gates compiled handlers.
# When set, the daemon checks that the feature is compiled in before
# marking the extension operational. Omit for pure-Lua extensions.
rust_feature: foo

# Rust handler source files. Each file must live at src/handlers/<name>
# and export a `register(handlers, async_handlers, desc_vec)` function
# matching the signature of base/CMS handler modules.
handler_files:
  - foo.rs
  - bar.rs

# Lua libraries shipped with this extension. Each must exist at
# functions/<name>.lua. FUNCTION LOAD'd on daemon start.
lua_libraries:
  - gnode_foo

# Commands this extension registers. Documentation only — actual
# registration is done by each handler's register() function.
commands:
  - foo_store
  - foo_retrieve

# Runtime gate: operator can disable an otherwise-valid extension here.
enabled: true
```

**Every handler file and every Lua library file listed here is covered
by the signature** (§4). Listing a file in the manifest and then
forgetting to `git commit` it breaks signing. Listing a file and
then editing it after signing breaks verification.

---

## 3. Writing a Rust handler

Each `src/handlers/<name>.rs` must expose a public `register()` with the
same signature as base + CMS handler modules:

```rust
// src/handlers/foo.rs
use std::collections::HashMap;
use crate::integration::command_handler::{
    CommandHandlerFn, AsyncCommandHandlerFn, CommandDescriptor,
};

pub fn register(
    handlers: &mut HashMap<String, CommandHandlerFn>,
    async_handlers: &mut HashMap<String, AsyncCommandHandlerFn>,
    desc_vec: &mut Vec<CommandDescriptor>,
) {
    handlers.insert("foo_store".to_string(), foo_store);
    // … async_handlers.insert(…);
    // … desc_vec.push(…);
}

fn foo_store(/* params */) -> /* CommandResult */ {
    // …
}
```

Build.rs stages these files into `OUT_DIR/<name>_handlers/` and emits
an `include!()` stub so the gNode daemon can dispatch them. You do not
edit the daemon source to register new commands — the `register()` in
your handler is invoked by build-generated `register_signed_extensions()`.

---

## 4. Signature scope (what actually gets signed)

The signature is NOT over `extension.yaml` alone. It is over a
**canonical-hashes text form** that covers the manifest PLUS sha256
hashes of every handler file and every Lua library file:

```
format-version: 1
extension: <name>
extension-yaml-sha256: <hex>
handler: <filename> <hex>              (sorted by filename, lowercase hex)
...
lua-library: <name> <hex>              (sorted by name, lowercase hex)
...
```

Every byte that ends up executing — Rust handlers, Lua functions —
is hash-bound. An attacker who writes to `GNODE_EXT_DIR` can no longer
swap `.rs` or `.lua` bodies while keeping the manifest signature valid.

The signer and all verifiers (`build.rs`, runtime `extensions/mod.rs`, `ext_supervisor.rs`)
compute this canonical text byte-identically (format-version 1 for build-staged
handler sources; format-version 2 for out-of-process worker binaries + Lua libs).
When an ML-DSA-65 signing seed is supplied, `extension.pq.sig` (3,309 bytes) signs
the same canonical text alongside `extension.sig`.

---

## 5. Signing an extension

For v1 build-staged / Lua extensions:

```bash
# First time: receive the priv key from the project author out-of-band,
# chmod 600 it, store offline.
chmod 600 ~/keys/ext_signer.key

# Sign. This writes extension.sig next to extension.yaml.
cd ~/my-extension
/opt/geodineum/gNode/scripts/geodineum-sign-extensions.sh \
    ~/my-extension \
    --key ~/keys/ext_signer.key
```

The script prints the canonical form it signed. Diff it against
expectations before trusting the result.

To re-sign after editing a handler or Lua file:

```bash
/opt/geodineum/gNode/scripts/geodineum-sign-extensions.sh \
    ~/my-extension --key ~/keys/ext_signer.key --force
```

For v2 out-of-process worker extensions (and hybrid PQ signing with `extension.pq.sig`),
use the offline `gnode-daemon` subcommands:

```bash
# Generate an offline hybrid Ed25519 + ML-DSA-65 author keypair + ext_author.rs snippet
gnode-daemon pq-keygen --out ~/keys/author-v2

# Sign a v2 worker directory (writes extension.sig and optionally extension.pq.sig)
gnode-daemon sign-worker \
    --dir ~/my-worker-extension \
    --key ~/keys/author-v2/ed25519.key \
    --pq-key ~/keys/author-v2/mldsa65.key
```

Set `GNODE_EXT_REQUIRE_PQ=true` in the daemon environment to require a valid
ML-DSA-65 `extension.pq.sig` alongside `extension.sig`.

---

## 6. Installing a signed extension

```bash
# Copy or symlink the extension repo under GNODE_EXT_DIR.
sudo ln -s /home/you/my-extension /opt/geodineum/extensions/my-extension
sudo systemctl restart gnode-daemon
```

At startup the daemon will:
1. Discover `/opt/geodineum/extensions/my-extension/`.
2. Re-compute the canonical hashes and verify the signature.
3. If valid: register the extension's commands, FUNCTION LOAD its Lua
   libraries.
4. If invalid: log a warning and skip the extension entirely. The
   daemon continues without it.

---

## 7. Signer rotation (zero-downtime via `AUTHOR_KEYSET`)

Author signing identities live in the versioned `AUTHOR_KEYSET` slice in
`daemon/src/ext_author.rs`, where each `AuthorKeyEntry` carries a `key_id`,
an Ed25519 pubkey, an optional 1,952-byte ML-DSA-65 pubkey, and a lifecycle
`AuthorKeyStatus` (`Active`, `Deprecated { sunset_epoch_s }`, or `Revoked`).

Zero-downtime rotation:

```bash
# 1. Generate a new hybrid Ed25519 + ML-DSA-65 keypair (offline).
gnode-daemon pq-keygen --out ~/new-ext-keys

# 2. Append the new `Active` entry to `AUTHOR_KEYSET` in `daemon/src/ext_author.rs`
#    (keep the previous key `Active` or `Deprecated` during rollout).
# 3. Rebuild and deploy `gnode-daemon`.
cd ~/gh/gNode/daemon
cargo build --release

# 4. Re-sign extensions with the new key (writes extension.sig + extension.pq.sig).
gnode-daemon sign-worker --dir ~/my-worker-extension \
    --key ~/new-ext-keys/ed25519.key \
    --pq-key ~/new-ext-keys/mldsa65.key

# 5. Once all deployed extensions are re-signed, mark the old `AUTHOR_KEYSET`
#    entry `Deprecated` (with optional sunset) and later `Revoked`.
```

Losing an active private key prevents signing new releases under that `key_id`
until rotated in `AUTHOR_KEYSET`. **Keep an off-machine backup.**
