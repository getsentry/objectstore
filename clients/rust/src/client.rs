use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::BoxStream;
use objectstore_types::metadata::{Compression, ExpirationPolicy};
use objectstore_types::scope;
use objectstore_types::usecase::{InvalidUsecaseName, Usecase as UsecaseName};
use reqwest::RequestBuilder;
use url::Url;

use crate::IntoTokenProvider;
use crate::auth::{TokenProvider, TokenRequest};

const USER_AGENT: &str = concat!("objectstore-client/", env!("CARGO_PKG_VERSION"));

#[derive(Debug)]
struct ClientBuilderInner {
    service_url: Url,
    propagate_traces: bool,
    reqwest_builder: reqwest::ClientBuilder,
    token: Option<TokenProvider>,
    spool_dir: Option<PathBuf>,
}

impl ClientBuilderInner {
    /// Applies defaults that cannot be overridden by the caller.
    fn apply_defaults(mut self) -> Self {
        self.reqwest_builder = self
            .reqwest_builder
            // hickory-dns: Controlled by the `reqwest/hickory-dns` feature flag
            // we are dealing with de/compression ourselves:
            .no_brotli()
            .no_deflate()
            .no_gzip()
            .no_zstd();
        self
    }
}

/// Builder to create a [`Client`].
#[must_use = "call .build() on this ClientBuilder to create a Client"]
#[derive(Debug)]
pub struct ClientBuilder(crate::Result<ClientBuilderInner>);

impl ClientBuilder {
    /// Creates a new [`ClientBuilder`], configured with the given `service_url`.
    ///
    /// To perform CRUD operations, one has to create a [`Client`], and then scope it to a [`Usecase`]
    /// and Scope in order to create a [`Session`].
    pub fn new(service_url: impl reqwest::IntoUrl) -> Self {
        let service_url = match service_url.into_url() {
            Ok(url) => url,
            Err(err) => return Self(Err(err.into())),
        };
        if service_url.cannot_be_a_base() {
            return ClientBuilder(Err(crate::Error::InvalidUrl {
                message: "service_url cannot be a base".to_owned(),
            }));
        }

        let reqwest_builder = reqwest::Client::builder()
            // We define just a connection timeout by default but do not limit reads. A connect
            // timeout of 100ms is still very conservative, but should provide a sensible upper
            // bound to expected request latencies.
            .connect_timeout(Duration::from_millis(100))
            .user_agent(USER_AGENT);

        Self(Ok(ClientBuilderInner {
            service_url,
            propagate_traces: false,
            reqwest_builder,
            token: None,
            spool_dir: None,
        }))
    }

    /// Changes whether the `sentry-trace` header will be sent to Objectstore
    /// to take advantage of Sentry's distributed tracing.
    ///
    /// By default, tracing headers will not be propagated.
    pub fn propagate_traces(mut self, propagate_traces: bool) -> Self {
        if let Ok(ref mut inner) = self.0 {
            inner.propagate_traces = propagate_traces;
        }
        self
    }

    /// Defines a read timeout for the [`reqwest::Client`].
    ///
    /// The read timeout is defined to be "between consecutive read operations", for example between
    /// chunks of a streaming response. For more fine-grained configuration of this and other
    /// timeouts, use [`Self::configure_reqwest`].
    ///
    /// By default, no read timeout and a connect timeout of 100ms is set.
    pub fn timeout(self, timeout: Duration) -> Self {
        let Ok(mut inner) = self.0 else { return self };
        inner.reqwest_builder = inner.reqwest_builder.read_timeout(timeout);
        Self(Ok(inner))
    }

    /// Calls the closure with the underlying [`reqwest::ClientBuilder`].
    ///
    /// By default, the ClientBuilder is configured to create a reqwest Client with a connect and read timeout of 500ms and a user agent identifying this library.
    pub fn configure_reqwest<F>(self, closure: F) -> Self
    where
        F: FnOnce(reqwest::ClientBuilder) -> reqwest::ClientBuilder,
    {
        let Ok(mut inner) = self.0 else { return self };
        inner.reqwest_builder = closure(inner.reqwest_builder);
        Self(Ok(inner))
    }

    /// Sets the authentication token to use for requests to Objectstore.
    ///
    /// Accepts anything that implements [`IntoTokenProvider`]:
    /// - A [`TokenGenerator`](crate::TokenGenerator) — for internal services that have access to
    ///   an EdDSA keypair. The generator signs a fresh JWT for each request.
    /// - A `String` or `&str` — a pre-signed JWT, used as-is for every request.
    /// - An `Option` of any of the above — a `None` leaves the client unauthenticated, which is
    ///   convenient when authentication is configured conditionally.
    pub fn token(self, token: impl IntoTokenProvider) -> Self {
        let Ok(mut inner) = self.0 else { return self };
        inner.token = token.into_token_provider();
        Self(Ok(inner))
    }

    /// Sets the directory for temporary files used to prepare compressed resumable uploads.
    ///
    /// By default, the system temporary directory is used. The directory must already exist.
    /// If a temporary file cannot be created, uploads fall back to direct streaming.
    /// Temporary storage may outlive the upload while HTTP readers remain open.
    pub fn spool_dir(self, path: impl Into<PathBuf>) -> Self {
        let Ok(mut inner) = self.0 else { return self };
        inner.spool_dir = Some(path.into());
        Self(Ok(inner))
    }

    /// Returns a [`Client`] that uses this [`ClientBuilder`] configuration.
    ///
    /// # Errors
    ///
    /// This method fails if:
    /// - the given `service_url` is invalid or cannot be used as a base URL
    /// - the [`reqwest::Client`] fails to build. Refer to [`reqwest::ClientBuilder::build`] for
    ///   more information on when this can happen.
    pub fn build(self) -> crate::Result<Client> {
        let inner = self.0?.apply_defaults();

        Ok(Client {
            inner: Arc::new(ClientInner {
                reqwest: inner.reqwest_builder.build()?,
                service_url: inner.service_url,
                propagate_traces: inner.propagate_traces,
                token: inner.token,
                spool_dir: inner.spool_dir,
            }),
        })
    }
}

/// An identifier for a workload in Objectstore, along with defaults to use for all
/// operations within that Usecase.
///
/// Usecases need to be statically defined in Objectstore's configuration server-side.
/// Objectstore can make decisions based on the Usecase. For example, choosing the most
/// suitable storage backend.
///
/// Names must be 3–64 ASCII characters from `[A-Za-z0-9_-]`. Any permitted
/// character may appear in any position. Names are case-sensitive and are never
/// normalized.
#[derive(Debug, Clone)]
pub struct Usecase {
    name: UsecaseName,
    compression: Option<Compression>,
    expiration_policy: ExpirationPolicy,
    resumable_threshold_bytes: Option<u64>,
}

impl Usecase {
    /// Creates a Usecase, returning an error if the name is invalid.
    ///
    /// Use [`Self::from_static`] for statically defined names.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidUsecaseName`] if the name violates the naming rules on
    /// [`Usecase`].
    pub fn new(name: &str) -> Result<Self, InvalidUsecaseName> {
        Ok(Self::with_name(UsecaseName::new(name)?))
    }

    /// Creates a Usecase for a statically defined name.
    ///
    /// Use [`Self::new`] for dynamic names. The result can initialize a `static`:
    ///
    /// ```
    /// use objectstore_client::Usecase;
    ///
    /// static ATTACHMENTS: Usecase = Usecase::from_static("attachments");
    /// assert_eq!(ATTACHMENTS.name(), "attachments");
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if the name violates the naming rules on [`Usecase`]. In a const
    /// context, this panic is reported as a compile error.
    #[track_caller]
    pub const fn from_static(name: &'static str) -> Self {
        Self::with_name(UsecaseName::from_static(name))
    }

    /// Creates a Usecase with the default compression and expiration policy.
    const fn with_name(name: UsecaseName) -> Self {
        Self {
            name,
            compression: Some(Compression::Zstd),
            // `ExpirationPolicy::default()` isn't callable in a const fn.
            expiration_policy: ExpirationPolicy::Manual,
            resumable_threshold_bytes: Some(256 * 1024 * 1024),
        }
    }

    /// Returns the name of this usecase.
    #[inline]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Returns the compression algorithm to use for operations within this usecase.
    #[inline]
    pub fn compression(&self) -> Option<Compression> {
        self.compression
    }

    /// Sets the compression algorithm to use for operations within this usecase.
    ///
    /// It's still possible to override this default on each operation's builder.
    ///
    /// By default, [`Compression::Zstd`] is used. Pass [`None`] to disable compression.
    pub fn with_compression(self, compression: impl Into<Option<Compression>>) -> Self {
        Self {
            compression: compression.into(),
            ..self
        }
    }

    /// Returns the expiration policy to use by default for operations within this usecase.
    #[inline]
    pub fn expiration_policy(&self) -> ExpirationPolicy {
        self.expiration_policy
    }

    /// Sets the expiration policy to use for operations within this usecase.
    ///
    /// It's still possible to override this default on each operation's builder.
    ///
    /// By default, [`ExpirationPolicy::Manual`] is used, meaning that objects won't automatically
    /// expire.
    pub fn with_expiration_policy(self, expiration_policy: ExpirationPolicy) -> Self {
        Self {
            expiration_policy,
            ..self
        }
    }

    /// Returns the automatic resumable upload threshold, or [`None`] if disabled.
    pub fn resumable_threshold_bytes(&self) -> Option<u64> {
        self.resumable_threshold_bytes
    }

    /// Sets the minimum remaining input size for automatic resumable uploads.
    ///
    /// Defaults to 256 MiB, measured before client compression. Pass [`None`] to disable or
    /// zero to include every supported payload. Individual uploads can override this using
    /// [`crate::PutBuilder::resumable_threshold_bytes`]. See [`crate::PutBuilder`] for eligibility.
    pub fn with_resumable_threshold_bytes(mut self, threshold: impl Into<Option<u64>>) -> Self {
        self.resumable_threshold_bytes = threshold.into();
        self
    }

    /// Creates a new custom [`Scope`].
    ///
    /// Add parts to it using [`Scope::push`].
    ///
    /// Generally, [`Usecase::for_organization`] and [`Usecase::for_project`] should fit most usecases,
    /// so prefer using those methods rather than creating your own custom [`Scope`].
    pub fn scope(&self) -> Scope {
        Scope::new(self.clone())
    }

    /// Creates a new [`Scope`] tied to the given organization.
    pub fn for_organization(&self, organization: u64) -> Scope {
        Scope::for_organization(self.clone(), organization)
    }

    /// Creates a new [`Scope`] tied to the given organization and project.
    pub fn for_project(&self, organization: u64, project: u64) -> Scope {
        Scope::for_project(self.clone(), organization, project)
    }
}

#[derive(Debug)]
pub(crate) struct ScopeInner {
    usecase: Usecase,
    scopes: scope::Scopes,
}

impl ScopeInner {
    #[inline]
    pub(crate) fn usecase(&self) -> &Usecase {
        &self.usecase
    }

    #[inline]
    pub(crate) fn scopes(&self) -> &scope::Scopes {
        &self.scopes
    }
}

/// A [`Scope`] is a sequence of key-value pairs that defines a (possibly nested) namespace within a
/// [`Usecase`].
///
/// To construct a [`Scope`], use [`Usecase::for_organization`], [`Usecase::for_project`], or
/// [`Usecase::scope`] for custom scopes.
#[derive(Debug)]
pub struct Scope(pub(crate) crate::Result<ScopeInner>);

impl Scope {
    /// Creates a new root-level Scope for the given usecase.
    ///
    /// Using a custom Scope is discouraged, prefer using [`Usecase::for_organization`] or [`Usecase::for_project`] instead.
    pub fn new(usecase: Usecase) -> Self {
        Self(Ok(ScopeInner {
            usecase,
            scopes: scope::Scopes::empty(),
        }))
    }

    fn for_organization(usecase: Usecase, organization: u64) -> Self {
        Self::new(usecase).push("org", organization)
    }

    fn for_project(usecase: Usecase, organization: u64, project: u64) -> Self {
        Self::for_organization(usecase, organization).push("project", project)
    }

    /// Extends this Scope by creating a new sub-scope nested within it.
    pub fn push<V>(self, key: &str, value: V) -> Self
    where
        V: std::fmt::Display,
    {
        let result = self.0.and_then(|mut inner| {
            inner.scopes.push(key, value)?;
            Ok(inner)
        });

        Self(result)
    }

    /// Creates a session for this scope using the given client.
    ///
    /// # Errors
    ///
    /// Returns an error if the scope is invalid (e.g. it contains invalid characters).
    pub fn session(self, client: &Client) -> crate::Result<Session> {
        client.session(self)
    }
}

#[derive(Debug)]
pub(crate) struct ClientInner {
    spool_dir: Option<PathBuf>,
    reqwest: reqwest::Client,
    service_url: Url,
    propagate_traces: bool,
    token: Option<TokenProvider>,
}

impl ClientInner {
    pub fn spool_dir(&self) -> Option<&Path> {
        self.spool_dir.as_deref()
    }

    pub fn token_generator(&self) -> Option<&crate::TokenGenerator> {
        match &self.token {
            Some(TokenProvider::Generator(generator)) => Some(generator),
            Some(TokenProvider::Static(_)) | None => None,
        }
    }
}

/// A client for Objectstore. Use [`Client::builder`] to configure and construct a Client.
///
/// To perform CRUD operations, one has to create a Client, and then scope it to a [`Usecase`]
/// and Scope in order to create a [`Session`].
///
/// If your Objectstore instance enforces authorization checks, you must provide
/// authentication via [`ClientBuilder::token`]. It accepts anything that converts
/// into a [`TokenProvider`]:
///
/// - **[`TokenGenerator`](crate::TokenGenerator)** — for internal services that have access to
///   an EdDSA keypair. The generator signs a fresh JWT for each request, scoped to the
///   specific usecase and scope being accessed.
/// - **`String` / `&str`** — a pre-signed JWT, used as-is for every request.
///   Use this for external services that receive a token from another source.
///
/// # Examples
///
/// Internal service with a keypair:
///
/// ```no_run
/// use std::time::Duration;
/// use objectstore_client::{Client, SecretKey, TokenGenerator, Usecase};
/// use objectstore_types::auth::Permission;
///
/// # async fn example() -> objectstore_client::Result<()> {
/// let token_generator = TokenGenerator::new(SecretKey {
///         secret_key: "<safely inject secret key>".into(),
///         kid: "my-service".into(),
///     })?
///     .expiry_seconds(30)
///     .permissions(&[Permission::ObjectRead]);
///
/// let client = Client::builder("http://localhost:8888/")
///     .timeout(Duration::from_secs(1))
///     .propagate_traces(true)
///     .token(token_generator)
///     .build()?;
/// # Ok(())
/// # }
/// ```
///
/// External service with a pre-signed JWT (obtained via
/// [`TokenGenerator::create_token`](crate::TokenGenerator::create_token)):
///
/// ```no_run
/// use objectstore_client::{Client, SecretKey, TokenGenerator, Usecase};
///
/// # fn example() -> objectstore_client::Result<()> {
/// let scope = Usecase::from_static("my_app").for_project(42, 1337);
/// let token = TokenGenerator::new(SecretKey {
///     secret_key: "<private key>".into(),
///     kid: "my-service".into(),
/// })?.create_token(&scope).sign()?;
///
/// let client = Client::builder("http://localhost:8888/")
///     .token(token)
///     .build()?;
/// # Ok(())
/// # }
/// ```
///
/// Optional authentication — pass an `Option` straight through, leaving the client
/// unauthenticated when it is `None`:
///
/// ```no_run
/// use objectstore_client::Client;
///
/// # fn example() -> objectstore_client::Result<()> {
/// // Authenticate only if a token is present in the environment.
/// let token_opt = std::env::var("OBJECTSTORE_TOKEN").ok();
///
/// let client = Client::builder("http://localhost:8888/")
///     .token(token_opt)
///     .build()?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Client {
    inner: Arc<ClientInner>,
}

impl Client {
    /// Creates a new [`Client`], configured with the given `service_url` and default
    /// configuration.
    ///
    /// Use [`Client::builder`] for more fine-grained configuration.
    ///
    /// # Errors
    ///
    /// This method fails if [`ClientBuilder::build`] fails.
    pub fn new(service_url: impl reqwest::IntoUrl) -> crate::Result<Client> {
        ClientBuilder::new(service_url).build()
    }

    /// Convenience function to create a [`ClientBuilder`].
    pub fn builder(service_url: impl reqwest::IntoUrl) -> ClientBuilder {
        ClientBuilder::new(service_url)
    }

    /// Returns the configured spool directory.
    ///
    /// `None` means the system temporary directory is used.
    pub fn spool_dir(&self) -> Option<&Path> {
        self.inner.spool_dir()
    }

    /// Creates a session for the given scope using this client.
    ///
    /// # Errors
    ///
    /// Returns an error if the scope is invalid (e.g. it contains invalid characters).
    pub fn session(&self, scope: Scope) -> crate::Result<Session> {
        scope.0.map(|inner| Session {
            scope: inner.into(),
            client: self.inner.clone(),
        })
    }
}

/// Represents a session with Objectstore, tied to a specific Usecase and Scope within it.
///
/// Create a Session using [`Client::session`] or [`Scope::session`].
#[derive(Debug, Clone)]
pub struct Session {
    pub(crate) scope: Arc<ScopeInner>,
    pub(crate) client: Arc<ClientInner>,
}

/// The type of [`Stream`](futures_util::Stream) to be used for a PUT request.
pub type ClientStream = BoxStream<'static, io::Result<Bytes>>;

impl Session {
    /// Generates a GET url to the object with the given `key`.
    ///
    /// For a time-limited URL that authorizes GET and HEAD, use [`Self::presigned_object_url`].
    ///
    /// This can then be used by downstream services to fetch the given object.
    /// NOTE however that the service does not strictly follow HTTP semantics,
    /// in particular in relation to `Accept-Encoding`.
    pub fn object_url(&self, object_key: &str) -> Url {
        let mut url = self.client.service_url.clone();

        // `path_segments_mut` can only error if the url is cannot-be-a-base,
        // and we check that in `ClientBuilder::new`, therefore this will never panic.
        let mut segments = url.path_segments_mut().unwrap();
        segments
            .push("v1")
            .push("objects")
            .push(self.scope.usecase.name())
            .push(&self.scope.scopes.as_api_path().to_string())
            .extend(object_key.split('/'));
        drop(segments);

        url
    }

    /// Returns a token authorizing access to this session's scope.
    ///
    /// With a [`TokenGenerator`](crate::TokenGenerator), each call signs a fresh token whose expiry
    /// starts now, using the configured permissions; use [`create_token`](Self::create_token) to
    /// narrow either.
    ///
    /// If a pre-signed token was used to construct the client, it is returned verbatim, including
    /// its original expiry.
    ///
    /// Returns `None` if the client was constructed without authentication.
    ///
    /// # Errors
    ///
    /// Returns an error if a new token cannot be signed with the configured key. Retrieving a
    /// pre-signed token never fails.
    pub fn get_token(&self) -> crate::Result<Option<String>> {
        match self.client.token {
            Some(TokenProvider::Generator(ref generator)) => {
                generator.request_inner(&self.scope).sign().map(Some)
            }
            Some(TokenProvider::Static(ref token)) => Ok(Some(token.clone())),
            None => Ok(None),
        }
    }

    /// Creates a new token with configurable permissions and expiry.
    ///
    /// Use this to produce a static token that can be handed to an external service
    /// with lower permissions than the current session.
    ///
    /// # Errors
    ///
    /// This requires a [`TokenGenerator`](crate::TokenGenerator) to sign a new token.
    /// If not available, this will result in an error. To retrieve a token with the current
    /// session's default permissions and expiry, use [`get_token`](Self::get_token) instead.
    pub fn create_token(&self) -> crate::Result<Option<TokenRequest<'_>>> {
        match self.client.token {
            Some(TokenProvider::Generator(ref generator)) => {
                Ok(Some(generator.request_inner(&self.scope)))
            }
            Some(TokenProvider::Static(_)) => Err(crate::Error::StaticTokenOverride),
            None => Ok(None),
        }
    }

    fn batch_url(&self) -> Url {
        let mut url = self.client.service_url.clone();

        // `path_segments_mut` can only error if the url is cannot-be-a-base,
        // and we check that in `ClientBuilder::new`, therefore this will never panic.
        let mut segments = url.path_segments_mut().unwrap();
        segments
            .push("v1")
            .push("objects:batch")
            .push(self.scope.usecase().name())
            .push(&self.scope.scopes.as_api_path().to_string())
            .push(""); // trailing slash
        drop(segments);

        url
    }

    fn prepare_builder(&self, mut builder: RequestBuilder) -> crate::Result<RequestBuilder> {
        if let Some(token) = self.get_token()? {
            builder = builder.header("x-os-auth", format!("Bearer {token}"));
        }
        if self.client.propagate_traces {
            let trace_headers =
                sentry_core::configure_scope(|scope| Some(scope.iter_trace_propagation_headers()));
            for (header_name, value) in trace_headers.into_iter().flatten() {
                builder = builder.header(header_name, value);
            }
        }
        Ok(builder)
    }

    pub(crate) fn request(
        &self,
        method: reqwest::Method,
        object_key: &str,
    ) -> crate::Result<RequestBuilder> {
        let url = self.object_url(object_key);
        let builder = self.client.reqwest.request(method, url);
        self.prepare_builder(builder)
    }

    pub(crate) fn batch_request(&self) -> crate::Result<RequestBuilder> {
        let url = self.batch_url();
        let builder = self.client.reqwest.post(url);
        self.prepare_builder(builder)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_usecase_construction() {
        let name = "Debug_Files-123";
        assert_eq!(Usecase::from_static(name).name(), name);
        assert_eq!(Usecase::new(name).unwrap().name(), name);
        assert!(matches!(
            Usecase::new("_"),
            Err(InvalidUsecaseName::InvalidLength)
        ));
        assert!(matches!(
            Usecase::new("testing/org=999/injected"),
            Err(InvalidUsecaseName::InvalidChar(7))
        ));
    }

    #[test]
    fn test_usecase_from_static_const() {
        const USECASE: Usecase = Usecase::from_static("testing");
        assert_eq!(USECASE.name(), "testing");
        assert_eq!(USECASE.compression(), Some(Compression::Zstd));
        assert_eq!(USECASE.expiration_policy(), ExpirationPolicy::default());
    }

    #[test]
    #[should_panic(expected = "invalid usecase name")]
    fn test_invalid_usecase_panics() {
        Usecase::from_static("testing/org=999/injected");
    }

    #[test]
    fn test_object_url() {
        let client = Client::new("http://127.0.0.1:8888/").unwrap();
        let usecase = Usecase::from_static("testing");
        let scope = usecase
            .for_project(12345, 1337)
            .push("app_slug", "email_app");
        let session = client.session(scope).unwrap();

        assert_eq!(
            session.object_url("foo/bar").to_string(),
            "http://127.0.0.1:8888/v1/objects/testing/org=12345;project=1337;app_slug=email_app/foo/bar"
        )
    }

    #[test]
    fn test_object_url_with_base_path() {
        let client = Client::new("http://127.0.0.1:8888/api/prefix").unwrap();
        let usecase = Usecase::from_static("testing");
        let scope = usecase.for_project(12345, 1337);
        let session = client.session(scope).unwrap();

        assert_eq!(
            session.object_url("foo/bar").to_string(),
            "http://127.0.0.1:8888/api/prefix/v1/objects/testing/org=12345;project=1337/foo/bar"
        )
    }
}
