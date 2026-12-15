use std::time::{Duration, SystemTime};

use jsonwebtoken::{Algorithm, crypto};
pub use objectstore_types::headers::ContentDisposition;
use objectstore_types::presign::{
    CanonicalRequest, MAX_PRESIGN_DURATION, PARAM_DURATION, PARAM_KID, PARAM_SIG, PARAM_TIMESTAMP,
};
use reqwest::Method;
use url::Url;

use super::{TokenError, TokenProvider};
use crate::instrument::OperationSpan;
use crate::{Error, Session};

impl Session {
    /// Creates a builder for a time-limited URL authorizing GET and HEAD on one object.
    ///
    /// Both methods use the same signature. Anyone with the URL can use it without
    /// an auth token until it expires. Pass the URL on verbatim, as changes to the
    /// encoded path or query values invalidate the signature. Credentials, query
    /// parameters and fragments from the service URL are excluded.
    ///
    /// **Experimental:** this API may change in a future release.
    ///
    /// ```no_run
    /// # fn example(session: &objectstore_client::Session) -> objectstore_client::Result<()> {
    /// use std::time::Duration;
    /// use objectstore_client::ContentDisposition;
    ///
    /// let url = session.presigned_object_url("my/file.txt").sign()?;
    /// let inline = session.presigned_object_url("my/file.txt")
    ///     .duration(Duration::from_secs(1800))
    ///     .response_content_disposition(ContentDisposition::Inline)
    ///     .sign()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn presigned_object_url<'a>(&'a self, key: &'a str) -> PresignedUrlBuilder<'a> {
        PresignedUrlBuilder {
            session: self,
            key,
            duration: Duration::from_secs(3600),
            disposition: None,
        }
    }
}

/// A pre-signed URL configured through [`Session::presigned_object_url`].
#[must_use = "call .sign() to generate the URL"]
#[derive(Debug)]
pub struct PresignedUrlBuilder<'a> {
    session: &'a Session,
    key: &'a str,
    duration: Duration,
    disposition: Option<ContentDisposition>,
}

impl PresignedUrlBuilder<'_> {
    /// Sets the validity from signing time, defaulting to one hour.
    ///
    /// Fractional seconds round up. The maximum is seven days.
    pub fn duration(mut self, duration: Duration) -> Self {
        self.duration = duration;
        self
    }

    /// Signs a content disposition for the response, retaining the stored filename.
    ///
    /// By default the option is omitted and the server uses attachment.
    pub fn response_content_disposition(mut self, disposition: ContentDisposition) -> Self {
        self.disposition = Some(disposition);
        self
    }

    /// Signs the URL locally with the session's [`TokenGenerator`](crate::TokenGenerator).
    ///
    /// Only the generator's signing key is used. Its JWT permissions and expiry
    /// do not apply to pre-signed URLs. The server requires read access for the key.
    ///
    /// # Errors
    ///
    /// Returns an error if the session has no generator, the duration exceeds seven
    /// days, the URL would drop part of the object key (a `.` or `..` path segment,
    /// tab, or newline), or signing fails.
    pub fn sign(self) -> crate::Result<Url> {
        let Some(TokenProvider::Generator(generator)) = &self.session.client.token else {
            return Err(Error::MissingTokenGenerator);
        };
        if self.duration > MAX_PRESIGN_DURATION {
            return Err(Error::PresignDurationTooLong);
        }
        // URL normalization would silently sign a different object.
        if self.key.contains(['\t', '\r', '\n'])
            || self.key.split('/').any(|part| matches!(part, "." | ".."))
        {
            return Err(Error::InvalidUrl {
                message: "cannot sign an object key containing dot segments, tabs or newlines"
                    .into(),
            });
        }

        let span = OperationSpan::storage("objectstore.presign", self.session, Some(self.key));
        span.in_scope(|| {
            let mut url = self.session.object_url(self.key);
            // The recipient only needs the public origin, path and signed parameters.
            url.set_username("")
                .and_then(|()| url.set_password(None))
                .map_err(|()| Error::InvalidUrl {
                    message: "cannot remove credentials from service URL".into(),
                })?;
            url.set_query(None);
            url.set_fragment(None);

            let timestamp = humantime::format_rfc3339_seconds(SystemTime::now());
            let seconds = self.duration.as_secs() + u64::from(self.duration.subsec_nanos() != 0);
            {
                let mut query = url.query_pairs_mut();
                query
                    .append_pair(PARAM_KID, &generator.kid)
                    .append_pair(PARAM_TIMESTAMP, &timestamp.to_string())
                    .append_pair(PARAM_DURATION, &seconds.to_string());
                if let Some(disposition) = self.disposition {
                    query.append_pair("response-content-disposition", disposition.as_str());
                }
            }

            // Sign the exact encoded path and query using the generator's existing Ed25519 key.
            let canonical = CanonicalRequest::new(&Method::GET, url.path(), url.query());
            let signature = crypto::sign(
                canonical.as_bytes(),
                &generator.encoding_key,
                Algorithm::EdDSA,
            )
            .map_err(TokenError)?;
            url.query_pairs_mut().append_pair(PARAM_SIG, &signature);
            Ok(url)
        })
    }
}
