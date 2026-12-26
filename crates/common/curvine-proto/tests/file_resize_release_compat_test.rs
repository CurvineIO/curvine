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

//! Wire compatibility for `FileResizeRequest.release_block_id` and
//! `FileResizeResponse.release_applied`.
//!
//! The field is what lets a sparse extend release the pre-allocated block it
//! never wrote on the resize request itself. Both directions have to decode:
//! a new client talking to an old master must not lose the resize, and a new
//! master must see "no release" when an old client omits the field. The reply
//! travels the other way: a client that asked for a release has to be able to
//! tell whether the master applied it, so an old master's reply must decode
//! without the field instead of failing the resize.

use curvine_proto::{FileAllocOptsProto, FileResizeRequest, FileResizeResponse};
use prost::Message;

fn sample_opts() -> FileAllocOptsProto {
    FileAllocOptsProto {
        truncate: true,
        off: 0,
        len: 4 * 1024 * 1024,
        mode: 0,
    }
}

/// A legacy client's view of FileResizeRequest: fields 1-3 only, no release.
#[derive(Clone, PartialEq, ::prost::Message)]
struct LegacyFileResizeRequest {
    #[prost(string, required, tag = "1")]
    path: String,
    #[prost(message, required, tag = "2")]
    opts: FileAllocOptsProto,
    #[prost(int64, optional, tag = "3")]
    inode_id: Option<i64>,
}

#[test]
fn test_file_resize_request_release_block_round_trip() {
    let req = FileResizeRequest {
        path: "/a.log".to_string(),
        opts: sample_opts(),
        inode_id: Some(7),
        release_block_id: Some(11),
    };

    let encoded = req.encode_to_vec();
    let decoded = FileResizeRequest::decode(encoded.as_slice()).unwrap();

    assert_eq!(decoded.path, "/a.log");
    assert_eq!(decoded.inode_id, Some(7));
    assert_eq!(decoded.release_block_id, Some(11));
    assert_eq!(decoded.opts.len, 4 * 1024 * 1024);
}

#[test]
fn test_legacy_file_resize_request_decodes_without_a_release() {
    // Old client + new master: the payload has no tag 4, so the master sees no
    // release and extends the file exactly as before.
    let legacy = LegacyFileResizeRequest {
        path: "/a.log".to_string(),
        opts: sample_opts(),
        inode_id: Some(7),
    };

    let encoded = legacy.encode_to_vec();
    let decoded = FileResizeRequest::decode(encoded.as_slice()).unwrap();

    assert_eq!(decoded.path, "/a.log");
    assert_eq!(decoded.inode_id, Some(7));
    assert_eq!(decoded.opts.len, 4 * 1024 * 1024);
    assert_eq!(decoded.release_block_id, None);
}

#[test]
fn test_legacy_file_resize_request_ignores_the_release_field() {
    // New client + old master: the encoder always writes tag 4, and an old
    // master's decoder drops the unknown field instead of failing the resize.
    let encoded = FileResizeRequest {
        path: "/a.log".to_string(),
        opts: sample_opts(),
        inode_id: Some(7),
        release_block_id: Some(11),
    }
    .encode_to_vec();

    let decoded = LegacyFileResizeRequest::decode(encoded.as_slice()).unwrap();

    assert_eq!(decoded.path, "/a.log");
    assert_eq!(decoded.inode_id, Some(7));
    assert_eq!(decoded.opts.len, 4 * 1024 * 1024);
}

/// The reply an old master sends: the block list only, no release outcome.
#[derive(Clone, PartialEq, ::prost::Message)]
struct LegacyFileResizeResponse {
    #[prost(message, required, tag = "1")]
    file_blocks: curvine_proto::FileBlocksProto,
}

#[test]
fn test_file_resize_response_release_applied_round_trip() {
    let rep = FileResizeResponse {
        file_blocks: Default::default(),
        release_applied: Some(true),
    };

    let decoded = FileResizeResponse::decode(rep.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded.release_applied, Some(true));
}

#[test]
fn test_legacy_file_resize_response_decodes_without_a_release_outcome() {
    // New client + old master: the decode still succeeds (the resize itself
    // must not be lost), and the absent outcome is what tells the client the
    // release was ignored.
    let legacy = LegacyFileResizeResponse {
        file_blocks: Default::default(),
    };

    let decoded = FileResizeResponse::decode(legacy.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded.release_applied, None);
}

#[test]
fn test_legacy_file_resize_response_reader_ignores_the_release_outcome() {
    // New master + old client: the encoder writes tag 2 and an old client's
    // decoder drops it instead of failing.
    let encoded = FileResizeResponse {
        file_blocks: Default::default(),
        release_applied: Some(false),
    }
    .encode_to_vec();

    let decoded = LegacyFileResizeResponse::decode(encoded.as_slice()).unwrap();
    assert_eq!(decoded.file_blocks, Default::default());
}
