// Regression coverage for the XML shape of a listing entry. quick-xml
// serializes a bare `Option` without `skip_serializing_if` as an empty
// `<Owner/>` element instead of dropping it, and botocore reads that empty
// element as a present-but-incomplete Owner - exactly what aws-chunked and the
// s3tests listing suites saw (`test_object_list_fetchowner_defaultempty`).

use curvine_s3_gateway::s3::dto::{
    ListObjectContent, ListObjectResult, ListObjectsV1Result, Owner, S3_NAMESPACE,
};

fn list_entry(owner: Option<Owner>) -> ListObjectContent {
    ListObjectContent {
        key: "test/foo".to_string(),
        last_modified: None,
        etag: Some("\"etag\"".to_string()),
        size: 1,
        storage_class: None,
        owner,
    }
}

#[test]
fn a_missing_owner_is_omitted_not_serialised_empty() {
    let xml = quick_xml::se::to_string(&list_entry(None)).unwrap();
    assert!(!xml.contains("Owner"), "owner-less entry emitted {xml}");
    assert!(xml.contains("<Key>test/foo</Key>"));
}

#[test]
fn a_present_owner_is_serialised() {
    let owner = Owner {
        id: "id".to_string(),
        display_name: "name".to_string(),
    };
    let xml = quick_xml::se::to_string(&list_entry(Some(owner))).unwrap();
    assert!(xml.contains("<Owner>"), "{xml}");
    assert!(xml.contains("<ID>id</ID>"), "{xml}");
}

#[test]
fn list_v1_and_v2_serialise_etag_with_s3_casing() {
    let v1 = ListObjectsV1Result {
        xmlns: S3_NAMESPACE.to_string(),
        name: "bucket".to_string(),
        prefix: String::new(),
        marker: String::new(),
        next_marker: None,
        max_keys: Some(1000),
        delimiter: None,
        encoding_type: None,
        is_truncated: false,
        contents: vec![list_entry(None)],
        common_prefixes: Vec::new(),
    };
    let v1_xml = quick_xml::se::to_string(&v1).unwrap();
    assert!(v1_xml.contains("<ETag>&quot;etag&quot;</ETag>"), "{v1_xml}");
    assert!(!v1_xml.contains("<Etag>"), "{v1_xml}");

    let v2 = ListObjectResult {
        name: "bucket".to_string(),
        key_count: Some(1),
        max_keys: Some(1000),
        contents: vec![list_entry(None)],
        ..Default::default()
    };
    let v2_xml = quick_xml::se::to_string(&v2).unwrap();
    assert!(v2_xml.contains("<ETag>&quot;etag&quot;</ETag>"), "{v2_xml}");
    assert!(!v2_xml.contains("<Etag>"), "{v2_xml}");
}
