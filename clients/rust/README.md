# Objectstore Client

The client is used to interface with the [Objectstore](https://getsentry.github.io/objectstore/) backend. It handles
responsibilities like transparent compression, and making sure that uploads and
downloads are done as efficiently as possible.

## Quick Start

```rust
use objectstore_client::{Client, Usecase, Result};

async fn example() -> Result<()> {
    let client = Client::new("http://localhost:8888/")?;
    let session = Usecase::from_static("attachments")
        .for_project(42, 1337)
        .session(&client)?;

    // Upload
    let response = session.put("Hello, world!").send().await?;

    // Download
    let object = session.get(&response.key).send().await?.expect("object to exist");
    let payload = object.payload().await?;

    // Delete
    session.delete(&response.key).send().await?;

    Ok(())
}
```

## Core Concepts

### Usecases and Scopes

A [`Usecase`] represents a server-side namespace with its own configuration defaults.
Its name must follow the naming rules documented on [`Usecase`]. Use
[`Usecase::from_static`] for statically defined names and [`Usecase::new`] for dynamic names.
Within a Usecase, [`Scope`]s provide further isolation — typically keyed by organization
and project IDs. A [`Session`] ties a Client to a specific Usecase + Scope for operations.

Scope components form a hierarchical path, so their order matters:
`org=42;project=1337` and `project=1337;org=42` are different scopes. The convenience
method [`Usecase::for_project`] pushes `org` then `project` in the recommended order.

```rust,ignore
// Scope with org and project (recommended first components)
let session = Usecase::from_static("attachments")
    .for_project(42, 1337)
    .session(&client)?;

// Additional components are appended after org/project
let session = Usecase::from_static("attachments")
    .for_project(42, 1337)
    .push("app_slug", "email_app")
    .session(&client)?;
```

### Expiration

Objects can expire automatically using Time To Live (from creation) or Time To Idle
(from last access). Defaults are set at the Usecase level and can be overridden per-upload.
Without an expiration policy, objects use `Manual` expiration (no auto-deletion).

**We strongly recommend setting an expiration policy on every Usecase** to prevent
unbounded storage growth. Choose `TimeToIdle` for cache-like data that should stay
alive while actively used, or `TimeToLive` for data with a fixed retention period.

```rust,ignore
use std::time::Duration;
use objectstore_client::ExpirationPolicy;

// Set default expiration on the Usecase
Usecase::from_static("attachments")
    .with_expiration_policy(ExpirationPolicy::TimeToIdle(Duration::from_secs(30 * 86400)));

// Override per-upload
session.put("payload")
    .expiration_policy(ExpirationPolicy::TimeToLive(Duration::from_secs(3600)))
    .send().await?;
```

Use [`Session::extend_expiry`] to keep an existing object longer.

```rust,no_run
# async fn example(session: objectstore_client::Session) -> objectstore_client::Result<()> {
use std::time::Duration;
use objectstore_client::ExpiryExtension;

session.extend_expiry("key", ExpiryExtension::FromNow(Duration::from_secs(30 * 86400)))
    .send().await?;
# Ok(())
# }
```

See [`ExpiryExtension`] for target options and [`Session::extend_expiry`] for
outcome handling.

### Origin Tracking

We encourage setting the `origin` on every upload to track where the payload was
originally obtained from (e.g., the IP address of the Sentry SDK or CLI). This is
optional but helps with auditing and debugging.

```rust,ignore
session.put("payload").origin("203.0.113.42").send().await?;
```

### Compression

Uploads are compressed with Zstd by default, and downloads are transparently decompressed.
See [`Compression`] for available options. Compression can be overridden per-upload:

```rust,ignore
use objectstore_client::Compression;

// upload as-is and record no encoding:
session.put(video_data)
    .compress(None)
    .send().await?;

// upload as-is, but record the encoding so that downloads still decompress:
session.put(zstd_data)
    .precompressed(Compression::Zstd)
    .send().await?;
```

To receive a compressed payload without decompressing it — for example, when forwarding
to a system that accepts zstd natively — use `accept_encoding` on the get request:

```rust,ignore
use objectstore_client::Compression;

// Returns zstd-compressed bytes; metadata.compression is preserved.
let response = session.get(key)
    .accept_encoding([Compression::Zstd])
    .send().await?
    .expect("object to exist");

assert_eq!(response.metadata.compression, Some(Compression::Zstd));
let compressed_bytes = response.payload().await?;
```

### Custom Metadata

Arbitrary key-value pairs can be attached to objects and retrieved on download.

```rust,ignore
session.put("payload")
    .append_metadata("source", "upload-service")
    .send().await?;
```

Metadata keys are case-insensitive: ASCII letters are lowercased before sending. A key must be
non-empty and consist only of `a-z`, `0-9`, and the symbols `_ - | ~ % $ # + . :`. Anything else,
such as whitespace or non-ASCII characters, is rejected.

### Resumable Uploads

The Objectstore server supports an additional API to perform PUT operations in a way
that allows resuming. After a failed request, the upload can resume from the
server's persisted offset.

Large PUTs automatically use resumable uploads.
See [`PutBuilder`] for eligibility, configuration, and recovery behavior.

### Manual Resumable Uploads

> **Feature flag required:** Enable `resumable-upload-api` to use this API.
>
> ```toml
> objectstore-client = { version = "...", features = ["resumable-upload-api"] }
> ```

Use this API only if you need granular control over resumable upload operations.
Most users should not need this, and instead rely on automatic behavior implemented by [`PutBuilder`].
If you need more controls to customize that behavior, please open an issue.

It's recommended to always try to upload the whole object in a single request if
possible, as that's always the more efficient approach.

**Important:** resumable uploads do not automatically compress chunk contents. The `compression`
setting only records how the object is encoded; the caller must compress the payload accordingly.
The object length and all offsets refer to the bytes after compression.

When manually slicing non-final chunks, use sizes that are multiples of `upload.granularity()`.
All chunks except the last must be at least as large as the granularity.
If a non-final chunk is larger than the granularity but its size is not a multiple of it, then the
server may persist only its aligned prefix.

```rust,no_run
# #[cfg(feature = "resumable-upload-api")]
# mod example {

use bytes::Bytes;
use anyhow::{Context as _, Result};
use objectstore_client::{Error, Session, UploadProgress};

async fn upload_large_object(session: &Session, object: Bytes) -> Result<()> {
    let upload = session
        .create_upload(object.len() as u64)
        .key("my-large-object")
        .content_type("application/octet-stream")
        .send()
        .await?
        // Fall back to a regular Session::put.
        .context("resumable upload declined for this object")?;

    let mut offset = 0;
    loop {
        // Send everything after the authoritative offset.
        // The first request therefore attempts to upload the whole object in one request.
        offset = match upload
            .put(offset, object.slice(offset as usize..))
            .send()
            .await
        {
            Ok(UploadProgress::Complete) => return Ok(()),
            Ok(UploadProgress::Incomplete { offset: next }) => next,
            Err(Error::UploadOffsetMismatch { offset: next }) => next,
            Err(err) => return Err(err.into()),
        };
    }
}
# }
# fn main() {}
```

### Many API

The Many API allows you to enqueue multiple requests that the client can execute using Objectstore's batch endpoint, minimizing network overhead.

`send()` returns a stream of the results of each operation. Results are **not** guaranteed to be in the order they were originally enqueued in.

```rust
use futures_util::StreamExt as _;
use objectstore_client::{Client, Usecase, OperationResult, Result};

async fn example_batch() -> Result<()> {
    let client = Client::new("http://localhost:8888/")?;
    let session = Usecase::from_static("attachments")
        .for_project(42, 1337)
        .session(&client)?;

    let mut results = session
        .many()
        .push(session.put("file1 contents").key("file1"))
        .push(session.put("file2 contents").key("file2"))
        .push(session.put("file3 contents").key("file3"))
        .send()
        .await;

    while let Some(result) = results.next().await {
        match result {
            OperationResult::Put(_key, Ok(_response)) => { /* ... */ }
            OperationResult::Get(_key, Ok(_object)) => { /* ... */ }
            OperationResult::Delete(_key, Ok(_response)) => { /* ... */ }
            OperationResult::Head(_key, Ok(_metadata)) => { /* ... */ }
            OperationResult::Put(_key, Err(_e))
            | OperationResult::Get(_key, Err(_e))
            | OperationResult::Delete(_key, Err(_e))
            | OperationResult::Head(_key, Err(_e)) => { /* handle per-op error */ }
            OperationResult::Error(_e) => { /* unattributable error */ }
        }
    }

    Ok(())
}
```

If you don't need to inspect individual operation results and just want to fail if any error occurs,
use `error_for_failures` which drains the stream and returns all errors at once:

```rust,ignore
session
    .many()
    .push(session.put("file1 contents").key("file1"))
    .push(session.put("file2 contents").key("file2"))
    .push(session.put("file3 contents").key("file3"))
    .send()
    .await
    .error_for_failures()
    .await
    .map_err(|errors| { /* Iterator<Item = objectstore_client::Error> */ })?;
```

### Authentication

If your Objectstore instance enforces authorization, you must configure authentication
via [`ClientBuilder::token`]. It accepts either:

- A **[`TokenGenerator`]** — for internal services that have access to an EdDSA keypair.
  The generator signs a fresh JWT for each request, scoped to the specific usecase
  and scope being accessed.
- A **`String` / `&str`** — a pre-signed JWT, used as-is for every request.
  Use this for external services that receive a token from another source.
- An `Option` of any of the above — useful for chained builder calls.

```rust,ignore
use objectstore_client::{Client, SecretKey, TokenGenerator, Usecase};

// Option 1: Internal service with a keypair
let client = Client::builder("http://localhost:8888/")
    .token(
        TokenGenerator::new(SecretKey {
            secret_key: "<private key>".into(),
            kid: "my-service".into(),
        })?
    )
    .build()?;

// Option 2: External service with a pre-signed JWT
// Use TokenGenerator::create_token() to obtain a static token from an authority
let scope = Usecase::from_static("my_app").for_project(42, 1337);
let generator = TokenGenerator::new(SecretKey {
    secret_key: "<private key>".into(),
    kid: "my-service".into(),
})?;
let token = generator.create_token(&scope).sign()?;

// Then pass the token directly to a client builder.
let client = Client::builder("http://localhost:8888/")
    .token(token)
    .build()?;
```

To create a token with narrower permissions or a different expiry, use the
methods on the token request returned from `create_token`.

For a time-limited link to one object, use [`Session::presigned_object_url`]
with a [`TokenGenerator`]. The URL authorizes both GET and HEAD without a
separate token. This API is experimental.

### Tracing

With the `tracing` feature, every operation that talks to Objectstore runs in an
`INFO` span, which Sentry's `sentry-tracing` integration captures with the op
`objectstore.<operation>` and the name `<op> <usecase>`, for example
`objectstore.get attachments`.

```toml
objectstore-client = { version = "...", features = ["tracing"] }
```

## Feature flags

- `tracing`: enables spans for all operations (see Tracing above) and diagnostic events
- `resumable-upload-api`: enables the manual Resumable Uploads API (see above)
- `native-tls` (default): uses the platform's TLS library, such as OpenSSL on Linux
- `rustls`: uses rustls with the aws-lc-rs crypto provider, unless the application
  installs another provider with `rustls::crypto::CryptoProvider::install_default`
- `rustls-no-provider`: uses rustls without bundling a crypto provider. The
  application must install one with `rustls::crypto::CryptoProvider::install_default`
  before it builds the client, otherwise building the client panics
- `hickory-dns` (default): resolves hostnames with the hickory DNS resolver

To use rustls, disable the default features:

```toml
objectstore-client = { version = "...", default-features = false, features = ["rustls", "hickory-dns"] }
```

## Configuration

In production, store the [`Client`] and [`Usecase`] in a `static` and reuse them.
The following shows all available builder options with their defaults:

```rust
use std::time::Duration;
use std::sync::LazyLock;
use objectstore_client::{Client, Usecase, Result};

static CLIENT: LazyLock<Client> = LazyLock::new(|| {
    Client::builder("http://localhost:8888/")
        // .propagate_traces(true) // default: false
        // .timeout(Duration::from_secs(5)) // default: no read timeout (connect: 100ms)
        // .configure_reqwest(|builder| { ... }) // customize the reqwest::ClientBuilder
        // .token(token_generator) // see Authentication section
        .build()
        .expect("Objectstore client to build successfully")
});

static ATTACHMENTS: Usecase = Usecase::from_static("attachments");

async fn example() -> Result<()> {
    let session = CLIENT.session(ATTACHMENTS.for_project(42, 1337))?;
    let response = session.put("Hello, world!").send().await?;

    Ok(())
}
```

See [`ClientBuilder`] for all available options, including authentication via
[`TokenGenerator`].

See the [API docs](https://getsentry.github.io/objectstore/rust/objectstore_client/) for full reference documentation.

## License

Like Sentry, Objectstore is licensed under the FSL. See the `LICENSE.md` file
and [this blog post](https://blog.sentry.io/introducing-the-functional-source-license-freedom-without-free-riding/)
for more information.
