use super::*;
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

const HEAD: &str = "200 OK\r\nContent-Length: 5\r\nETag: \"abc-2\"\r\nx-amz-version-id: v1\r\n\r\n";
const PART: &str = "206 Partial Content\r\nContent-Length: 3\r\nContent-Range: bytes 2-4/5\r\nETag: \"abc-2\"\r\nx-amz-version-id: v1\r\n\r\nxyz";

fn adapter(endpoint: &str, prefix: &str) -> Result<S3> {
    S3::new(
        endpoint,
        "test",
        "bucket",
        prefix,
        S3CredentialHolder::new("fixture".into(), "fixture".into()),
    )
}

// Keep accepting until the operation completes, including unexpected retries.
async fn exchange<F: AsyncFnOnce(S3)>(prefix: &str, replies: &[&str], run: F) -> Vec<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s = adapter(
        &format!("http://{}", listener.local_addr().unwrap()),
        prefix,
    )
    .unwrap();
    let mut requests = Vec::new();
    let serve = async {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut stream).lines();
            let mut request = String::new();
            let mut signed = false;
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
                if line.to_ascii_lowercase().starts_with("authorization:") {
                    signed = line.contains("AWS4-HMAC-SHA256 ");
                } else {
                    request.push_str(&line);
                    request.push('\n');
                }
            }
            assert!(signed);
            assert!(request.starts_with("GET ") || request.starts_with("HEAD "));
            let reply = replies
                .get(requests.len())
                .expect("unexpected provider operation");
            requests.push(request);
            stream
                .write_all(format!("HTTP/1.1 {reply}").as_bytes())
                .await
                .unwrap();
        }
    };
    tokio::select! {
        ()=run(s)=>{},
        ()=serve=>unreachable!(),
        ()=tokio::time::sleep(Duration::from_secs(5))=>panic!("operation timed out"),
    }
    assert_eq!(requests.len(), replies.len());
    requests
}

fn list(items: &str, token: &str) -> String {
    let body = format!(
        "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>{}</IsTruncated>{items}{token}</ListBucketResult>",
        !token.is_empty()
    );
    format!("200 OK\r\nContent-Length: {}\r\n\r\n{body}", body.len())
}
fn item(key: &str, size: u64) -> String {
    format!("<Contents><Key>{key}</Key><Size>{size}</Size></Contents>")
}

#[tokio::test]
async fn paged_children_and_markers() {
    let first = list(
        &format!(
            "{}<CommonPrefixes><Prefix>a%2Bb/d/sub/</Prefix></CommonPrefixes>{}",
            item("a%2Bb/d/", 0),
            item("a%2Bb/d/sub/", 0)
        ),
        "<NextContinuationToken>x+/=&amp;</NextContinuationToken>",
    );
    let second = list(
        &format!(
            "{}{}",
            item("a%2Bb/d/sub/", 0),
            item("a%2Bb/d/%20%252F%23%3F%26%2B%C3%A9", 0)
        ),
        "",
    );
    let req = exchange("a+b/", &[&first, &second], async |s| {
        let p = s.list_page("d", None).await.unwrap();
        assert_eq!(p.entries, [Entry::Directory("sub".into())]);
        assert!(p.next.is_some());
        let p = s.list_page("d", p.next).await.unwrap();
        assert_eq!(p.entries, [Entry::File(" %2F#?&+é".into(), 0)]);
        assert!(p.next.is_none());
    })
    .await;
    for r in &req {
        assert!(r.starts_with("GET /bucket?"));
        for param in [
            "delimiter=%2F",
            "list-type=2",
            "prefix=a%2Bb%2Fd%2F",
            "encoding-type=url",
        ] {
            assert!(r.contains(param), "{r}");
        }
    }
    assert!(req[1].contains("continuation-token=x%2B%2F%3D%26"));
}

#[tokio::test]
async fn strict_scope() {
    for path in ["/a", "a//b", ".", "..", "a/../b", "a\\b", "a/./b", "a\0b"] {
        assert!(matches!(
            adapter("http://127.0.0.1", path),
            Err(Error::InvalidInput)
        ));
        exchange("safe", &[], async |s| {
            assert!(matches!(s.stat(path).await, Err(Error::InvalidInput)));
            assert!(matches!(
                s.list_page(path, None).await,
                Err(Error::InvalidInput)
            ));
        })
        .await;
    }
    for key in ["safeish/file", "safe/a/b", "safe/%xy"] {
        let reply = list(&item(key, 1), "");
        exchange("safe", &[&reply], async |s| {
            assert!(matches!(s.list_page("", None).await, Err(Error::Protocol)));
        })
        .await;
    }
}

#[tokio::test]
async fn exact_current_key_and_range() {
    for versioned in [true, false] {
        let strip = |s: &str| {
            if versioned {
                s.to_owned()
            } else {
                s.replace("x-amz-version-id: v1\r\n", "")
            }
        };
        let req = exchange("", &[&strip(HEAD), &strip(PART)], async |s| {
            let o = s.stat("d/ %2F#?&+é").await.unwrap();
            assert_eq!(o.size, 5);
            for range in [0..0, 4..6, 5..5, Range { start: 4, end: 2 }, 1..u64::MAX] {
                assert_eq!(
                    s.read_range_if_match(&o.identity, range).await,
                    Err(Error::InvalidRange)
                );
            }
            assert_eq!(
                s.read_range_if_match(&o.identity, 2..5).await.unwrap(),
                "xyz"
            );
        })
        .await;
        for (r, method) in req.iter().zip(["HEAD", "GET"]) {
            assert!(
                r.starts_with(&format!(
                    "{method} /bucket/d/%20%252F%23%3F%26%2B%C3%A9 HTTP/"
                )),
                "{r}"
            );
        }
        assert!(req[1].contains("if-match: \"abc-2\"\n"));
        assert!(req[1].contains("range: bytes=2-4\n"));
    }
}

#[tokio::test]
async fn fail_closed_without_retry() {
    for (reply, error) in [
        ("412 Failed\r\n\r\n".into(), Error::VersionChanged),
        ("404 Missing\r\n\r\n".into(), Error::NotFound),
        ("401 Denied\r\n\r\n".into(), Error::AccessDenied),
        ("403 Denied\r\n\r\n".into(), Error::AccessDenied),
        ("429 Slow\r\n\r\n".into(), Error::RateLimited),
        ("503 Slow\r\n\r\n".into(), Error::RateLimited),
        ("500 Broken\r\n\r\n".into(), Error::Transport),
        (
            "307 Redirect\r\nLocation: /other\r\n\r\n".into(),
            Error::Protocol,
        ),
        (PART.replace("v1", "v2"), Error::VersionChanged),
        (
            PART.replace("x-amz-version-id: v1\r\n", ""),
            Error::VersionChanged,
        ),
        (PART.replace("abc-2", "other"), Error::VersionChanged),
        (PART.replace("206", "200"), Error::Protocol),
        (PART.replace("2-4", "1-3"), Error::Protocol),
        (
            PART.replace("3\r\nContent", "2\r\nContent")
                .replace("xyz", "xy"),
            Error::Protocol,
        ),
    ] {
        let req = exchange("safe", &[HEAD, &reply], async |s| {
            let o = s.stat("file").await.unwrap();
            assert_eq!(s.read_range_if_match(&o.identity, 2..5).await, Err(error));
        })
        .await;
        assert!(req[1].starts_with("GET /bucket/safe/file HTTP/"));
        assert!(req[1].contains("if-match: \"abc-2\""));
    }
}
#[tokio::test]
async fn reject_unsafe_validator() {
    for tag in ["*", "W/\"abc\"", "\"a\", \"b\"", "abc", ""] {
        let reply = HEAD.replace("\"abc-2\"", tag);
        exchange("", &[&reply], async |s| {
            assert!(matches!(s.stat("file").await, Err(Error::Protocol)));
        })
        .await;
    }
}

#[tokio::test]
async fn whole_bucket_and_bad_continuations() {
    let first = list(
        &item("folder%2F", 0),
        "<NextContinuationToken>same</NextContinuationToken>",
    );
    let req = exchange("", &[&first, &first], async |s| {
        let page = s.list_page("", None).await.unwrap();
        assert_eq!(page.entries, [Entry::Directory("folder".into())]);
        assert!(matches!(
            s.list_page("", page.next).await,
            Err(Error::Protocol)
        ));
    })
    .await;
    assert!(req[0].contains("delimiter=%2F"));
    exchange("", &[&first], async |s| {
        let p = s.list_page("", None).await.unwrap();
        assert!(matches!(
            s.list_page("other", p.next).await,
            Err(Error::InvalidInput)
        ));
    })
    .await;
}

#[tokio::test]
async fn dropped_connection_is_transport_failure() {
    exchange("", &[""], async |s| {
        assert!(matches!(s.stat("file").await, Err(Error::Transport)));
    })
    .await;
}

#[tokio::test]
async fn empty_object_and_missing_object() {
    let empty = HEAD.replace("Length: 5", "Length: 0");
    exchange("", &[&empty, "404 Missing\r\n\r\n"], async |s| {
        let o = s.stat("empty").await.unwrap();
        assert_eq!(o.size, 0);
        assert_eq!(
            s.read_range_if_match(&o.identity, 0..1).await,
            Err(Error::InvalidRange)
        );
        assert!(matches!(s.stat("gone").await, Err(Error::NotFound)));
    })
    .await;
}

#[tokio::test]
async fn standard_bucket_xml_and_scoped_identity() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>bucket</Name><Prefix>safe%2F</Prefix><KeyCount>2</KeyCount><MaxKeys>1000</MaxKeys>
<Delimiter>%2F</Delimiter><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>
<Contents><Key>safe%2Ffile</Key><ETag>&quot;abc-2&quot;</ETag><Size>5</Size><StorageClass>STANDARD</StorageClass></Contents>
<CommonPrefixes><Prefix>safe%2Ffolder%2F</Prefix></CommonPrefixes>
</ListBucketResult>"#;
    let reply = format!("200 OK\r\nContent-Length: {}\r\n\r\n{xml}", xml.len());
    exchange("safe", &[&reply, HEAD], async |s| {
        let page = s.list_page("", None).await.unwrap();
        assert_eq!(
            page.entries,
            [
                Entry::File("file".into(), 5),
                Entry::Directory("folder".into())
            ]
        );
        let object = s.stat("file").await.unwrap();
        let other = adapter("http://127.0.0.1", "other").unwrap();
        assert_eq!(
            other.read_range_if_match(&object.identity, 0..1).await,
            Err(Error::InvalidInput)
        );
    })
    .await;
}

#[tokio::test]
async fn manual_retry_resumes_the_same_page() {
    for error in [
        Error::VersionChanged,
        Error::AccessDenied,
        Error::NotFound,
        Error::Protocol,
        Error::InvalidInput,
        Error::InvalidRange,
    ] {
        assert!(!error.is_retryable());
    }
    assert!(Error::Transport.is_retryable());
    let first = list(
        &item("safe/", 0),
        "<NextContinuationToken>token</NextContinuationToken>",
    );
    let end = list(&item("safe/file", 1), "");
    let req = exchange("safe", &[&first, "429 Slow\r\n\r\n", &end], async |s| {
        let page = s.list_page("", None).await.unwrap();
        assert!(page.entries.is_empty());
        let Err(error) = s.list_page("", page.next.clone()).await else {
            panic!("throttling ignored")
        };
        assert!(error.is_retryable());
        let page = s.list_page("", page.next).await.unwrap();
        assert_eq!(page.entries, [Entry::File("file".into(), 1)]);
    })
    .await;
    assert_eq!(req[1].lines().next(), req[2].lines().next());
}

#[tokio::test]
async fn list_spaces_and_pluses_round_trip_to_exact_head() {
    let reply = list(
        &format!(
            "{}<CommonPrefixes><Prefix>my+%2B/dir+%2B/</Prefix></CommonPrefixes>",
            item("my+%2B/a+b%2Bc%20%252B", 5)
        ),
        "",
    );
    let requests = exchange("my +", &[&reply, HEAD], async |s| {
        let page = s.list_page("", None).await.unwrap();
        assert_eq!(
            page.entries,
            [
                Entry::File("a b+c %2B".into(), 5),
                Entry::Directory("dir +".into())
            ]
        );
        let Entry::File(name, _) = &page.entries[0] else {
            unreachable!()
        };
        s.stat(name).await.unwrap();
    })
    .await;
    assert!(requests[0].contains("prefix=my%20%2B%2F"));
    assert!(requests[1].starts_with("HEAD /bucket/my%20%2B/a%20b%2Bc%20%252B HTTP/"));
}

fn fixture_cursor() -> Cursor {
    Cursor {
        scope: Arc::new(()),
        prefix: "safe/".into(),
        token: String::new(),
        tokens: Default::default(),
        remaining_names: MAX_LIST_NAME_BYTES,
        remaining_tokens: MAX_LIST_NAME_BYTES,
        seen: Default::default(),
    }
}

fn parse_fixture(cursor: Cursor, items: &str, token: &str) -> Result<Page<Cursor>> {
    let response = list(items, token);
    let xml = response.split_once("\r\n\r\n").unwrap().1;
    cursor.parse(xml.as_bytes())
}

#[test]
fn scoped_invalid_names_keep_siblings() {
    let mut items = item("safe/ok", 4);
    for name in ["%FF", "%2E%2E", "a%5Cb", "a%00b", "/"] {
        items.push_str(&item(&format!("safe/{name}"), 0));
    }
    items.push_str(&item("safe/nonempty/", 4));
    let page = parse_fixture(fixture_cursor(), &items, "").unwrap();
    assert_eq!(page.omitted_invalid, 6);
    assert_eq!(page.entries, [Entry::File("ok".into(), 4)]);
}

#[test]
fn both_kinds_reach_inventory_once() {
    let file = item("safe/x", 1);
    let dir = "<CommonPrefixes><Prefix>safe/x/</Prefix></CommonPrefixes>";
    for pair in [format!("{file}{dir}"), format!("{dir}{file}")] {
        let page = parse_fixture(fixture_cursor(), &format!("{pair}{pair}"), "").unwrap();
        assert_eq!(page.entries.len(), 2);
        assert!(page.entries.contains(&Entry::Directory("x".into())));
        assert!(page.entries.contains(&Entry::File("x".into(), 1)));
    }

    let token = "<NextContinuationToken>next</NextContinuationToken>";
    for (early, late) in [(file.as_str(), dir), (dir, file.as_str())] {
        let first = parse_fixture(fixture_cursor(), early, token).unwrap();
        let second =
            parse_fixture(first.next.unwrap(), &format!("{late}{early}{late}"), "").unwrap();
        assert_eq!(first.entries.len(), 1);
        assert_eq!(second.entries.len(), 1);
        assert_ne!(first.entries, second.entries);
    }
}

#[test]
fn scoped_listing_preserves_pagination_and_protocol_checks() {
    let token = "<NextContinuationToken>next</NextContinuationToken>";
    let first = parse_fixture(fixture_cursor(), &item("safe/%FF", 1), token).unwrap();
    assert!(first.entries.is_empty());
    assert_eq!(first.omitted_invalid, 1);
    let cursor = first.next.unwrap();
    assert!(matches!(
        parse_fixture(cursor.clone(), "", token),
        Err(Error::Protocol)
    ));
    let second = parse_fixture(cursor, &item("safe/%2B+%252F", 7), "").unwrap();
    assert_eq!(second.entries, [Entry::File("+ %2F".into(), 7)]);
    assert_eq!(second.omitted_invalid, 0);
    assert!(second.next.is_none());
    for key in ["other/%FF", "safeish/x", "safe/a/b", "safe/%xy"] {
        assert!(matches!(
            parse_fixture(fixture_cursor(), &item(key, 1), ""),
            Err(Error::Protocol)
        ));
    }
}

#[tokio::test]
async fn preserve_cross_page_collisions_and_reject_foreign_cursors() {
    let file = item("x", 1);
    let dir = item("x/", 0);
    let first = list(&file, "<NextContinuationToken>next</NextContinuationToken>");
    let second = list(&format!("{dir}{file}{dir}"), "");
    exchange("", &[&first, &second], async |s| {
        let page = s.list_page("", None).await.unwrap();
        assert_eq!(page.entries, [Entry::File("x".into(), 1)]);
        let other = adapter("http://127.0.0.1", "").unwrap();
        assert!(matches!(
            other.list_page("", page.next.clone()).await,
            Err(Error::InvalidInput)
        ));
        let page = s.list_page("", page.next).await.unwrap();
        assert_eq!(page.entries, [Entry::Directory("x".into())]);
    })
    .await;
}

#[tokio::test]
async fn reject_invalid_listing_metadata() {
    for fields in [
        "<IsTruncated>false</IsTruncated>",
        "<EncodingType>raw</EncodingType><IsTruncated>false</IsTruncated>",
        "<EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>",
        "<EncodingType>url</EncodingType><IsTruncated>true</IsTruncated><NextContinuationToken/>",
        "<EncodingType>url</EncodingType><IsTruncated>false</IsTruncated><NextContinuationToken>x</NextContinuationToken>",
    ] {
        let reply = format!(
            "200 OK\r\nConnection: close\r\n\r\n<ListBucketResult>{fields}</ListBucketResult>"
        );
        exchange("", &[&reply], async |s| {
            assert!(matches!(s.list_page("", None).await, Err(Error::Protocol)));
        })
        .await;
    }
}

#[tokio::test]
async fn reject_changed_version_presence_missing_tag_and_excess_bytes() {
    for (head, part, expected) in [
        (
            HEAD.replace("x-amz-version-id: v1\r\n", ""),
            PART.into(),
            Error::VersionChanged,
        ),
        (
            HEAD.into(),
            PART.replace("ETag: \"abc-2\"\r\n", ""),
            Error::VersionChanged,
        ),
        (
            HEAD.into(),
            PART.replace("Length: 3", "Length: 4")
                .replace("xyz", "xyzz"),
            Error::Protocol,
        ),
    ] {
        exchange("", &[&head, &part], async |s| {
            let o = s.stat("file").await.unwrap();
            assert_eq!(
                s.read_range_if_match(&o.identity, 2..5).await,
                Err(expected)
            );
        })
        .await;
    }
}

#[test]
fn reject_non_origin_endpoints_and_invalid_buckets() {
    for endpoint in [
        "http://fixture@127.0.0.1",
        "http://127.0.0.1/path",
        "http://127.0.0.1/?query",
        "http://127.0.0.1/#fragment",
    ] {
        assert!(matches!(adapter(endpoint, ""), Err(Error::InvalidInput)));
    }
    for bucket in ["", ".", "..", "a/b", "a?b", "a#b"] {
        assert!(matches!(
            S3::new(
                "http://127.0.0.1",
                "test",
                bucket,
                "",
                S3CredentialHolder::new("fixture".into(), "fixture".into())
            ),
            Err(Error::InvalidInput)
        ));
    }
}

#[test]
fn invalid_names_count_once_across_provider_pages() {
    let item = item("safe/%FF", 1);
    let first = parse_fixture(
        fixture_cursor(),
        &item,
        "<NextContinuationToken>next</NextContinuationToken>",
    )
    .unwrap();
    let second = parse_fixture(first.next.unwrap(), &item, "").unwrap();
    assert_eq!(first.omitted_invalid + second.omitted_invalid, 1);
}

#[test]
fn cursor_bounds_full_key_before_retaining_malformed_children() {
    for prefix in ["", "%FF"] {
        let key = format!("safe/{prefix}{}", "x".repeat(1020));
        assert!(parse_fixture(fixture_cursor(), &item(&key, 1), "").is_err());
    }
}

#[test]
fn cursor_bounds_names_across_pages() {
    let mut cursor = fixture_cursor();
    for page in 0..3 {
        let names: String = (0..1000)
            .map(|i| item(&format!("safe/%FF{page}{i:03}{}", "x".repeat(995)), 1))
            .collect();
        let result = parse_fixture(
            cursor,
            &names,
            &format!("<NextContinuationToken>page{page}</NextContinuationToken>"),
        );
        if page == 2 {
            assert!(matches!(result, Err(Error::ListingTooLarge)));
            return;
        }
        cursor = result.unwrap().next.unwrap();
    }
}

#[test]
fn cursor_bounds_opaque_continuations() {
    let token = format!(
        "<NextContinuationToken>{}</NextContinuationToken>",
        "x".repeat(65537)
    );
    assert!(parse_fixture(fixture_cursor(), "", &token).is_err());
}

#[tokio::test]
async fn encoded_continuation_must_fit_the_next_request_uri() {
    for (token, fits) in [
        ("?".repeat(22000), false),
        ("a".repeat(65500), false),
        ("a".repeat(20000), true),
    ] {
        let first = list(
            "",
            &format!("<NextContinuationToken>{token}</NextContinuationToken>"),
        );
        exchange("safe", &[&first], async |s| {
            let page = s.list_page("", None).await;
            if fits {
                assert!(page.unwrap().next.is_some());
            } else {
                assert!(matches!(page, Err(Error::ListingTooLarge)));
            }
        })
        .await;
    }
}

#[tokio::test]
async fn confirm_empty_requires_a_scoped_matching_zero_length_response() {
    let empty = HEAD.replace("Length: 5", "Length: 0");
    for (response, expected) in [
        (empty.clone(), Ok(())),
        (
            empty.replace("200 OK", "206 Partial Content"),
            Err(Error::Protocol),
        ),
        (
            empty.replace("Content-Length: 0\r\n", ""),
            Err(Error::Protocol),
        ),
        // The server sends no body. Reject the length from headers alone.
        (HEAD.to_owned(), Err(Error::Protocol)),
        (
            empty.replace("abc-2", "changed"),
            Err(Error::VersionChanged),
        ),
        (empty.replace("v1", "v2"), Err(Error::VersionChanged)),
        (
            empty.replace("200 OK", "412 Precondition Failed"),
            Err(Error::VersionChanged),
        ),
    ] {
        let requests = exchange("", &[&empty, &response], async |s| {
            let object = s.stat("z").await.unwrap();
            let other = adapter("http://127.0.0.1:1", "").unwrap();
            assert_eq!(
                other.confirm_empty_if_match(&object.identity).await,
                Err(Error::InvalidInput)
            );
            assert_eq!(s.confirm_empty_if_match(&object.identity).await, expected);
        })
        .await;
        assert!(requests[1].starts_with("GET /bucket/z HTTP/"));
        assert!(requests[1].contains("if-match: \"abc-2\"\n"));
        assert!(!requests[1].contains("range:"));
    }
}
