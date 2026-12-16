mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use objectstore_client::{Client, ContentDisposition, Error, Usecase};
use reqwest::StatusCode;

use common::{test_server, test_session, test_token_generator};

#[tokio::test]
async fn presigned_url_authorizes_get_and_head() -> anyhow::Result<()> {
    let server = test_server().await;
    let session = test_session(&server);
    let key = "nested/café + %20?#.txt";
    session
        .put("hello")
        .key(key)
        .filename("hello.txt")
        .compress(None)
        .send()
        .await?;

    let url = session.presigned_object_url(key).build()?;
    let http = reqwest::Client::new();
    let response = http.get(url.clone()).send().await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-disposition"],
        r#"attachment; filename="hello.txt""#
    );
    assert_eq!(response.text().await?, "hello");
    assert_eq!(http.head(url).send().await?.status(), StatusCode::OK);

    let inline = session
        .presigned_object_url(key)
        .response_content_disposition(ContentDisposition::Inline)
        .build()?;
    let response = http.get(inline.clone()).send().await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-disposition"],
        r#"inline; filename="hello.txt""#
    );
    let tampered = inline.as_str().replace("=inline", "=attachment");
    assert_eq!(
        http.get(tampered).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    Ok(())
}

#[test]
fn presigned_url_options() -> anyhow::Result<()> {
    let session = Client::builder("https://user:pass@example.com/prefix?os_auth=token#fragment")
        .token(test_token_generator())
        .build()?
        .session(Usecase::from_static("testing").for_organization(1))?;

    let url = session.presigned_object_url("key").build()?;
    assert_eq!(url.username(), "");
    assert_eq!(url.password(), None);
    assert_eq!(url.fragment(), None);
    assert_eq!(url.path(), "/prefix/v1/objects/testing/org=1/key");
    let query: BTreeMap<_, _> = url.query_pairs().collect();
    assert!(!query.contains_key("os_auth"));
    assert_eq!(query["os_duration"], "3600");
    assert!(!query.contains_key("response-content-disposition"));

    let url = session
        .presigned_object_url("key")
        .duration(Duration::from_millis(1500))
        .response_content_disposition(ContentDisposition::Attachment)
        .build()?;
    let query: BTreeMap<_, _> = url.query_pairs().collect();
    assert_eq!(query["os_duration"], "2");
    assert_eq!(query["response-content-disposition"], "attachment");

    let week = Duration::from_secs(7 * 86400);
    session.presigned_object_url("key").duration(week).build()?;
    assert!(matches!(
        session
            .presigned_object_url("key")
            .duration(week + Duration::from_nanos(1))
            .build(),
        Err(Error::PresignDurationTooLong)
    ));
    for key in ["a/./b", "a/../b", "a\tb", "a\nb", "a\rb"] {
        assert!(matches!(
            session.presigned_object_url(key).build(),
            Err(Error::InvalidUrl { .. })
        ));
    }
    Ok(())
}

#[test]
fn presigned_url_requires_a_signing_key() -> anyhow::Result<()> {
    for token in [None, Some("static-token")] {
        let session = Client::builder("https://example.com")
            .token(token)
            .build()?
            .session(Usecase::from_static("testing").scope())?;
        assert!(matches!(
            session.presigned_object_url("key").build(),
            Err(Error::MissingTokenGenerator)
        ));
    }
    Ok(())
}
