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

//! Wire contract of the mandatory fields of the cluster-wide transfer budget
//! messages: `worker_id`, `worker_session_id` and `seq` of
//! `SyncTransferWorkerRequest`, `managed` of `SyncTransferWorkerResponse` and
//! `enabled` of `TransferConcurrencyResponse`.
//!
//! These five were first declared `required` and are `optional` now, with the
//! receiver checking that they are present. Builds with either declaration
//! can meet in one cluster during a rolling upgrade, so the `Required*`
//! messages below mirror the earlier declaration and the tests exchange
//! messages with them in both directions.
//!
//! `min_inflight_bytes` of `TransferConcurrencyRequest` and `overshoot_bytes`
//! of `TransferConcurrencyResponse` were added after the first builds with
//! this feature were deployed. The last two tests exchange those messages
//! with the messages as those builds declare them.

use curvine_proto::{
    SyncTransferWorkerRequest, SyncTransferWorkerResponse, TransferConcurrencyRequest,
    TransferConcurrencyResponse,
};
use prost::Message;

/// `SyncTransferWorkerRequest` with its identity declared `required`.
#[derive(Clone, PartialEq, ::prost::Message)]
struct RequiredSyncTransferWorkerRequest {
    #[prost(uint32, required, tag = "1")]
    worker_id: u32,
    #[prost(string, required, tag = "2")]
    worker_session_id: String,
    #[prost(uint64, required, tag = "3")]
    seq: u64,
    #[prost(string, optional, tag = "4")]
    controller_id: Option<String>,
    #[prost(int64, optional, tag = "5")]
    quota_bytes: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    used_bytes: Option<i64>,
    #[prost(int64, optional, tag = "7")]
    queued_bytes: Option<i64>,
    #[prost(int64, optional, tag = "8")]
    peak_bytes: Option<i64>,
    #[prost(int64, optional, tag = "9")]
    max_task_bytes: Option<i64>,
    #[prost(int64, optional, tag = "10")]
    completed_bytes_total: Option<i64>,
    #[prost(int64, optional, tag = "11")]
    released_bytes_total: Option<i64>,
    #[prost(uint64, optional, tag = "12")]
    released_tasks_total: Option<u64>,
    #[prost(int64, optional, tag = "13")]
    used_streams: Option<i64>,
    #[prost(int64, optional, tag = "14")]
    queued_streams: Option<i64>,
    #[prost(int64, optional, tag = "15")]
    max_task_streams: Option<i64>,
    #[prost(uint64, optional, tag = "16")]
    congestion_errors_total: Option<u64>,
}

/// `SyncTransferWorkerResponse` with `managed` declared `required`.
#[derive(Clone, PartialEq, ::prost::Message)]
struct RequiredSyncTransferWorkerResponse {
    #[prost(bool, required, tag = "1")]
    managed: bool,
    #[prost(string, optional, tag = "2")]
    controller_id: Option<String>,
    #[prost(int64, optional, tag = "3")]
    quota_bytes: Option<i64>,
    #[prost(int64, optional, tag = "4")]
    quota_streams: Option<i64>,
    #[prost(uint32, optional, tag = "5")]
    sync_interval_ms: Option<u32>,
    #[prost(bool, optional, tag = "6")]
    conflict: Option<bool>,
}

/// The head of `TransferConcurrencyResponse` with `enabled` declared
/// `required`. Its other fields were `optional` before and still are.
#[derive(Clone, PartialEq, ::prost::Message)]
struct RequiredTransferConcurrencyResponse {
    #[prost(bool, required, tag = "1")]
    enabled: bool,
    #[prost(string, optional, tag = "2")]
    controller_id: Option<String>,
    #[prost(int64, optional, tag = "3")]
    target_bytes: Option<i64>,
}

fn required_report(worker_id: u32, session: &str, seq: u64) -> RequiredSyncTransferWorkerRequest {
    RequiredSyncTransferWorkerRequest {
        worker_id,
        worker_session_id: session.to_string(),
        seq,
        controller_id: Some("controller-1".to_string()),
        quota_bytes: Some(48 << 20),
        used_bytes: Some(16 << 20),
        queued_bytes: Some(32 << 20),
        peak_bytes: Some(24 << 20),
        max_task_bytes: Some(16 << 20),
        completed_bytes_total: Some(1 << 30),
        released_bytes_total: Some(2 << 30),
        released_tasks_total: Some(128),
        used_streams: Some(4),
        queued_streams: Some(8),
        max_task_streams: Some(4),
        congestion_errors_total: Some(3),
    }
}

fn report(worker_id: u32, session: &str, seq: u64) -> SyncTransferWorkerRequest {
    SyncTransferWorkerRequest {
        worker_id: Some(worker_id),
        worker_session_id: Some(session.to_string()),
        seq: Some(seq),
        controller_id: Some("controller-1".to_string()),
        quota_bytes: Some(48 << 20),
        used_bytes: Some(16 << 20),
        queued_bytes: Some(32 << 20),
        peak_bytes: Some(24 << 20),
        max_task_bytes: Some(16 << 20),
        completed_bytes_total: Some(1 << 30),
        released_bytes_total: Some(2 << 30),
        released_tasks_total: Some(128),
        used_streams: Some(4),
        queued_streams: Some(8),
        max_task_streams: Some(4),
        congestion_errors_total: Some(3),
    }
}

/// The identities a worker can report, the all-zero one included: a
/// `required` field is written even when it holds the default value, and so
/// must a populated `optional` one be.
const IDENTITIES: [(u32, &str, u64); 2] = [(42, "session-1", 7), (0, "", 0)];

#[test]
fn a_report_from_a_required_peer_arrives_with_its_identity_present() {
    for (worker_id, session, seq) in IDENTITIES {
        let encoded = required_report(worker_id, session, seq).encode_to_vec();
        let decoded = SyncTransferWorkerRequest::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded, report(worker_id, session, seq));
    }
}

#[test]
fn a_report_from_this_build_is_what_a_required_peer_expects() {
    for (worker_id, session, seq) in IDENTITIES {
        let encoded = report(worker_id, session, seq).encode_to_vec();
        let expected = required_report(worker_id, session, seq);
        assert_eq!(encoded, expected.encode_to_vec());
        let decoded = RequiredSyncTransferWorkerRequest::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded, expected);
    }
}

#[test]
fn a_sync_answer_crosses_between_the_two_declarations_unchanged() {
    for managed in [true, false] {
        let required = RequiredSyncTransferWorkerResponse {
            managed,
            controller_id: managed.then(|| "controller-1".to_string()),
            quota_bytes: managed.then_some(48 << 20),
            quota_streams: managed.then_some(-1),
            sync_interval_ms: managed.then_some(1000),
            conflict: managed.then_some(false),
        };
        let optional = SyncTransferWorkerResponse {
            managed: Some(managed),
            controller_id: required.controller_id.clone(),
            quota_bytes: required.quota_bytes,
            quota_streams: required.quota_streams,
            sync_interval_ms: required.sync_interval_ms,
            conflict: required.conflict,
        };
        // `managed: false` is on the wire in both, so neither side has to
        // guess it from an empty answer.
        let encoded = optional.encode_to_vec();
        assert!(!encoded.is_empty());
        assert_eq!(encoded, required.encode_to_vec());
        assert_eq!(
            SyncTransferWorkerResponse::decode(encoded.as_slice()).unwrap(),
            optional
        );
        assert_eq!(
            RequiredSyncTransferWorkerResponse::decode(encoded.as_slice()).unwrap(),
            required
        );
    }
}

#[test]
fn a_budget_status_crosses_between_the_two_declarations_unchanged() {
    for enabled in [true, false] {
        let required = RequiredTransferConcurrencyResponse {
            enabled,
            controller_id: enabled.then(|| "controller-1".to_string()),
            target_bytes: enabled.then_some(64 << 20),
        };
        let optional = TransferConcurrencyResponse {
            enabled: Some(enabled),
            controller_id: required.controller_id.clone(),
            target_bytes: required.target_bytes,
            ..Default::default()
        };
        let encoded = optional.encode_to_vec();
        assert!(!encoded.is_empty());
        assert_eq!(encoded, required.encode_to_vec());
        assert_eq!(
            TransferConcurrencyResponse::decode(encoded.as_slice()).unwrap(),
            optional
        );
        assert_eq!(
            RequiredTransferConcurrencyResponse::decode(encoded.as_slice()).unwrap(),
            required
        );
    }
}

/// Why the receivers check: a message without one of the five decodes, under
/// either declaration. The `required` declaration reads the default value,
/// which is the answer "no budget" for `managed` and `enabled` and worker 0
/// for a report. Only the `optional` declaration shows that the field was
/// never sent.
#[test]
fn a_missing_mandatory_field_shows_only_under_the_optional_declaration() {
    let empty: &[u8] = &[];

    let report = SyncTransferWorkerRequest::decode(empty).unwrap();
    assert_eq!(report.worker_id, None);
    assert_eq!(report.worker_session_id, None);
    assert_eq!(report.seq, None);
    assert_eq!(
        SyncTransferWorkerResponse::decode(empty).unwrap().managed,
        None
    );
    assert_eq!(
        TransferConcurrencyResponse::decode(empty).unwrap().enabled,
        None
    );

    let report = RequiredSyncTransferWorkerRequest::decode(empty).unwrap();
    assert_eq!(report.worker_id, 0);
    assert_eq!(report.worker_session_id, "");
    assert_eq!(report.seq, 0);
    assert!(
        !RequiredSyncTransferWorkerResponse::decode(empty)
            .unwrap()
            .managed
    );
    assert!(
        !RequiredTransferConcurrencyResponse::decode(empty)
            .unwrap()
            .enabled
    );
}

/// `TransferConcurrencyRequest` before `min_inflight_bytes` was added.
#[derive(Clone, PartialEq, ::prost::Message)]
struct EarlierTransferConcurrencyRequest {
    #[prost(int64, optional, tag = "1")]
    max_connections: Option<i64>,
    #[prost(uint64, optional, tag = "2")]
    max_bandwidth: Option<u64>,
    #[prost(uint64, optional, tag = "3")]
    min_stream_rate: Option<u64>,
    #[prost(int64, optional, tag = "4")]
    max_inflight_bytes: Option<i64>,
    #[prost(bool, optional, tag = "5")]
    paused: Option<bool>,
}

/// An earlier service reads a request for both ends of the range as one for
/// the upper end: it skips the low end without an error. That is why
/// `cv transfer concurrency` compares the range in the answer with the one
/// it asked for. An earlier client's request leaves the low end unset.
#[test]
fn the_low_end_of_the_range_is_skipped_by_an_earlier_service_and_unset_by_an_earlier_client() {
    let both_ends = TransferConcurrencyRequest {
        min_inflight_bytes: Some(128 << 20),
        max_inflight_bytes: Some(8 << 30),
        paused: Some(true),
        ..Default::default()
    };
    let seen = EarlierTransferConcurrencyRequest::decode(both_ends.encode_to_vec().as_slice())
        .expect("an unknown field is skipped");
    assert_eq!(
        seen,
        EarlierTransferConcurrencyRequest {
            max_inflight_bytes: Some(8 << 30),
            paused: Some(true),
            ..Default::default()
        }
    );

    let upper_end = EarlierTransferConcurrencyRequest {
        max_connections: Some(500),
        max_inflight_bytes: Some(8 << 30),
        ..Default::default()
    };
    assert_eq!(
        TransferConcurrencyRequest::decode(upper_end.encode_to_vec().as_slice()).unwrap(),
        TransferConcurrencyRequest {
            max_connections: Some(500),
            max_inflight_bytes: Some(8 << 30),
            ..Default::default()
        }
    );
}

/// `TransferConcurrencyResponse` before `overshoot_bytes` was added, with
/// the fields the test compares.
#[derive(Clone, PartialEq, ::prost::Message)]
struct EarlierTransferConcurrencyResponse {
    #[prost(bool, optional, tag = "1")]
    enabled: Option<bool>,
    #[prost(int64, optional, tag = "5")]
    used_bytes: Option<i64>,
    #[prost(uint64, optional, tag = "26")]
    dispatch_blocked_budget: Option<u64>,
}

/// An earlier client skips the overshoot and reads the rest of the status.
/// An earlier service does not send it, which this build reads as unknown,
/// not as zero: `cv transfer concurrency` prints `-` for it.
#[test]
fn the_overshoot_is_skipped_by_an_earlier_client_and_unset_by_an_earlier_service() {
    let status = TransferConcurrencyResponse {
        enabled: Some(true),
        used_bytes: Some(96 << 20),
        dispatch_blocked_budget: Some(7),
        overshoot_bytes: Some(32 << 20),
        ..Default::default()
    };
    let earlier = EarlierTransferConcurrencyResponse {
        enabled: Some(true),
        used_bytes: Some(96 << 20),
        dispatch_blocked_budget: Some(7),
    };
    assert_eq!(
        EarlierTransferConcurrencyResponse::decode(status.encode_to_vec().as_slice())
            .expect("an unknown field is skipped"),
        earlier
    );
    let read = TransferConcurrencyResponse::decode(earlier.encode_to_vec().as_slice()).unwrap();
    assert_eq!(read.overshoot_bytes, None);
    assert_eq!(read.used_bytes, Some(96 << 20));
}
