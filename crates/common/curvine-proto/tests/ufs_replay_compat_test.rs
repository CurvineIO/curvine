// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Wire contract of the UFS replay messages.
//!
//! The first revision of these messages declared the always-set fields
//! `required`, and a master or client built from it has to keep working against
//! this one. The tags and types are the same and both sides always send those
//! fields, so the two schemas must produce and accept the same bytes.
//!
//! The skip request later gained `force` and the skip response `entries`. A
//! master and a client on either side of that change must still read each
//! other, which the mirrors of the previous skip messages below pin down.

use curvine_proto::{
    UfsReplayEntryProto, UfsReplayFailingProto, UfsReplayOpProto, UfsReplaySkipRequest,
    UfsReplaySkipResponse, UfsReplayStatusProto, UfsReplayStatusResponse, UfsReplayUnskipRequest,
    UfsReplayUnskipResponse,
};
use prost::Message;

#[derive(Clone, PartialEq, Message)]
struct RequiredUfsReplayOp {
    #[prost(string, required, tag = "1")]
    kind: String,
    #[prost(string, required, tag = "2")]
    path: String,
    #[prost(string, optional, tag = "3")]
    dst: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct RequiredUfsReplayFailing {
    #[prost(uint64, required, tag = "1")]
    index: u64,
    #[prost(uint64, required, tag = "2")]
    failures: u64,
    #[prost(uint64, required, tag = "3")]
    failing_for_ms: u64,
    #[prost(string, required, tag = "4")]
    error: String,
    #[prost(message, repeated, tag = "5")]
    ops: Vec<RequiredUfsReplayOp>,
}

#[derive(Clone, PartialEq, Message)]
struct RequiredUfsReplayStatus {
    #[prost(uint64, required, tag = "1")]
    applied: u64,
    #[prost(uint64, required, tag = "2")]
    ufs_applied: u64,
    #[prost(bool, required, tag = "3")]
    stalled: bool,
    #[prost(bool, required, tag = "4")]
    is_leader: bool,
    #[prost(uint64, repeated, packed = "false", tag = "5")]
    skip_indexes: Vec<u64>,
    #[prost(message, optional, tag = "6")]
    failing: Option<RequiredUfsReplayFailing>,
}

/// `UfsReplayStatusResponse` and `UfsReplaySkipResponse` had the same shape.
#[derive(Clone, PartialEq, Message)]
struct RequiredUfsReplayResponse {
    #[prost(message, required, tag = "1")]
    status: RequiredUfsReplayStatus,
}

/// The same status under both schemas: one that names a failing entry, one
/// whose failing entry carries only zero and empty values, and an idle one
/// whose values are all zero or `false`.
fn cases() -> Vec<(RequiredUfsReplayStatus, UfsReplayStatusProto)> {
    let failing = (
        RequiredUfsReplayStatus {
            applied: 50,
            ufs_applied: 41,
            stalled: true,
            is_leader: true,
            skip_indexes: vec![43, 44],
            failing: Some(RequiredUfsReplayFailing {
                index: 42,
                failures: 7,
                failing_for_ms: 61_000,
                error: "bad request".to_string(),
                ops: vec![
                    RequiredUfsReplayOp {
                        kind: "mkdir".to_string(),
                        path: "/mnt/a".to_string(),
                        dst: None,
                    },
                    RequiredUfsReplayOp {
                        kind: "rename".to_string(),
                        path: "/mnt/a".to_string(),
                        dst: Some("/mnt/b".to_string()),
                    },
                ],
            }),
        },
        UfsReplayStatusProto {
            applied: Some(50),
            ufs_applied: Some(41),
            stalled: Some(true),
            is_leader: Some(true),
            skip_indexes: vec![43, 44],
            failing: Some(UfsReplayFailingProto {
                index: Some(42),
                failures: Some(7),
                failing_for_ms: Some(61_000),
                error: Some("bad request".to_string()),
                ops: vec![
                    UfsReplayOpProto {
                        kind: Some("mkdir".to_string()),
                        path: Some("/mnt/a".to_string()),
                        dst: None,
                    },
                    UfsReplayOpProto {
                        kind: Some("rename".to_string()),
                        path: Some("/mnt/a".to_string()),
                        dst: Some("/mnt/b".to_string()),
                    },
                ],
            }),
        },
    );
    // `failing_for_ms` is 0 for an entry that started failing this millisecond.
    let just_failed = (
        RequiredUfsReplayStatus {
            applied: 1,
            ufs_applied: 0,
            stalled: false,
            is_leader: true,
            skip_indexes: vec![],
            failing: Some(RequiredUfsReplayFailing::default()),
        },
        UfsReplayStatusProto {
            applied: Some(1),
            ufs_applied: Some(0),
            stalled: Some(false),
            is_leader: Some(true),
            skip_indexes: vec![],
            failing: Some(UfsReplayFailingProto {
                index: Some(0),
                failures: Some(0),
                failing_for_ms: Some(0),
                error: Some(String::new()),
                ops: vec![],
            }),
        },
    );
    let idle = (
        RequiredUfsReplayStatus::default(),
        UfsReplayStatusProto {
            applied: Some(0),
            ufs_applied: Some(0),
            stalled: Some(false),
            is_leader: Some(false),
            skip_indexes: vec![],
            failing: None,
        },
    );
    vec![failing, just_failed, idle]
}

#[test]
fn a_master_with_the_required_schema_is_read_with_every_field_set() {
    for (required, optional) in cases() {
        let bytes = RequiredUfsReplayResponse { status: required }.encode_to_vec();

        let status = UfsReplayStatusResponse::decode(bytes.as_slice()).unwrap();
        assert_eq!(status.status.as_ref(), Some(&optional));
        let skip = UfsReplaySkipResponse::decode(bytes.as_slice()).unwrap();
        assert_eq!(skip.status, Some(optional));
    }
}

#[test]
fn a_client_with_the_required_schema_reads_this_master() {
    for (required, optional) in cases() {
        let expected = RequiredUfsReplayResponse { status: required };

        let status = UfsReplayStatusResponse {
            status: Some(optional.clone()),
        };
        // `entries` came later and is covered by its own tests below.
        let skip = UfsReplaySkipResponse {
            status: Some(optional),
            entries: vec![],
        };
        for bytes in [status.encode_to_vec(), skip.encode_to_vec()] {
            assert_eq!(
                RequiredUfsReplayResponse::decode(bytes.as_slice()).unwrap(),
                expected
            );
            // Not merely decodable by each other: the same bytes.
            assert_eq!(bytes, expected.encode_to_vec());
        }
    }
}

#[test]
fn an_absent_field_reaches_the_receiver_as_absent() {
    // prost does not enforce proto2 `required` on decode, so the required
    // schema read an empty body as an idle status.
    assert_eq!(
        RequiredUfsReplayResponse::decode(&[][..]).unwrap().status,
        RequiredUfsReplayStatus::default()
    );

    // With `optional` the receiver can tell the difference and refuse it.
    assert_eq!(
        UfsReplayStatusResponse::decode(&[][..]).unwrap().status,
        None
    );
    assert_eq!(UfsReplaySkipResponse::decode(&[][..]).unwrap().status, None);
    let status = UfsReplayStatusProto::decode(&[][..]).unwrap();
    assert_eq!(
        (
            status.applied,
            status.ufs_applied,
            status.stalled,
            status.is_leader
        ),
        (None, None, None, None)
    );
    let failing = UfsReplayFailingProto::decode(&[][..]).unwrap();
    assert_eq!(
        (
            failing.index,
            failing.failures,
            failing.failing_for_ms,
            failing.error
        ),
        (None, None, None, None)
    );
    let op = UfsReplayOpProto::decode(&[][..]).unwrap();
    assert_eq!((op.kind, op.path), (None, None));
}

/// The skip request as first released: no `force`.
#[derive(Clone, PartialEq, Message)]
struct PrevUfsReplaySkipRequest {
    #[prost(uint64, repeated, packed = "false", tag = "1")]
    indexes: Vec<u64>,
}

/// The skip response as first released: the status and nothing else.
#[derive(Clone, PartialEq, Message)]
struct PrevUfsReplaySkipResponse {
    #[prost(message, optional, tag = "1")]
    status: Option<UfsReplayStatusProto>,
}

#[test]
fn a_skip_request_from_the_previous_client_arrives_without_force() {
    let bytes = PrevUfsReplaySkipRequest {
        indexes: vec![1042, 1043],
    }
    .encode_to_vec();

    // The master has to tell "not sent" from "sent as false or true": absent
    // is what it maps to the guarded skip.
    let req = UfsReplaySkipRequest::decode(bytes.as_slice()).unwrap();
    assert_eq!(req.indexes, vec![1042, 1043]);
    assert_eq!(req.force, None);

    // And a request that leaves `force` out is byte-identical to the previous
    // client's, so nothing else about it can differ on the wire.
    let unset = UfsReplaySkipRequest {
        indexes: vec![1042, 1043],
        force: None,
    };
    assert_eq!(unset.encode_to_vec(), bytes);
}

#[test]
fn the_previous_master_reads_the_indexes_of_a_forced_skip_request() {
    for force in [Some(true), Some(false)] {
        let bytes = UfsReplaySkipRequest {
            indexes: vec![7],
            force,
        }
        .encode_to_vec();

        // It drops the flag it does not know, which is why the CLI checks the
        // failing index itself before it sends an unforced request.
        let req = PrevUfsReplaySkipRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(req.indexes, vec![7]);
    }
}

#[test]
fn the_skip_response_reads_the_same_with_and_without_entries() {
    let (_, status) = cases().remove(0);
    let entries = vec![
        UfsReplayEntryProto {
            index: Some(42),
            ops: vec![UfsReplayOpProto {
                kind: Some("rename".to_string()),
                path: Some("/mnt/a".to_string()),
                dst: Some("/mnt/b".to_string()),
            }],
            error: None,
        },
        UfsReplayEntryProto {
            index: Some(43),
            ops: vec![],
            error: Some("cannot decode journal entry 43".to_string()),
        },
    ];

    // This master, the previous client: the status is intact and the entries
    // it does not know are skipped.
    let bytes = UfsReplaySkipResponse {
        status: Some(status.clone()),
        entries: entries.clone(),
    }
    .encode_to_vec();
    let prev = PrevUfsReplaySkipResponse::decode(bytes.as_slice()).unwrap();
    assert_eq!(prev.status, Some(status.clone()));
    let this = UfsReplaySkipResponse::decode(bytes.as_slice()).unwrap();
    assert_eq!(this.entries, entries);

    // The previous master, this client: the same status and no entries.
    let bytes = PrevUfsReplaySkipResponse {
        status: Some(status.clone()),
    }
    .encode_to_vec();
    let this = UfsReplaySkipResponse::decode(bytes.as_slice()).unwrap();
    assert_eq!(this.status, Some(status));
    assert!(this.entries.is_empty());
}

#[test]
fn an_absent_field_of_the_newer_messages_reaches_the_receiver_as_absent() {
    let entry = UfsReplayEntryProto::decode(&[][..]).unwrap();
    assert_eq!((entry.index, entry.error), (None, None));
    assert!(entry.ops.is_empty());

    let unskip = UfsReplayUnskipResponse::decode(&[][..]).unwrap();
    assert_eq!(unskip.status, None);
    assert!(unskip.withdrawn.is_empty() && unskip.not_registered.is_empty());

    // The two index lists of an unskip response must not be swapped.
    let bytes = UfsReplayUnskipResponse {
        status: None,
        withdrawn: vec![1],
        not_registered: vec![2, 3],
    }
    .encode_to_vec();
    assert_eq!(bytes, [0x10, 1, 0x18, 2, 0x18, 3]);
    let req = UfsReplayUnskipRequest { indexes: vec![5] }.encode_to_vec();
    assert_eq!(req, [0x08, 5]);
}
