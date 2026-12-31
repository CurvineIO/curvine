// Copyright 2026 OPPO.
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

use prost::Message;

use crate::codec::{KvCommandKind, KvCommandProto};
use crate::{LabCommand, LabError, LabResult};

/// State-machine command decoded from an opaque normal entry payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvCommand {
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl KvCommand {
    pub fn set(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        Self::Set {
            key: key.into(),
            value: value.into(),
        }
    }

    pub fn delete(key: impl Into<Vec<u8>>) -> Self {
        Self::Delete { key: key.into() }
    }

    pub fn encode(&self) -> LabCommand {
        let proto = match self {
            Self::Set { key, value } => KvCommandProto {
                kind: KvCommandKind::KvSet as i32,
                key: key.clone(),
                value: value.clone(),
            },
            Self::Delete { key } => KvCommandProto {
                kind: KvCommandKind::KvDelete as i32,
                key: key.clone(),
                value: Vec::new(),
            },
        };
        LabCommand::new(proto.encode_to_vec())
    }

    pub fn decode(command: &LabCommand) -> LabResult<Self> {
        let proto = KvCommandProto::decode(command.as_bytes())?;
        let kind = KvCommandKind::from_i32(proto.kind)
            .ok_or_else(|| LabError::invalid(format!("unknown kv command kind: {}", proto.kind)))?;

        match kind {
            KvCommandKind::KvSet => Ok(Self::Set {
                key: proto.key,
                value: proto.value,
            }),
            KvCommandKind::KvDelete => {
                if !proto.value.is_empty() {
                    return Err(LabError::invalid("delete command carries a value"));
                }
                Ok(Self::Delete { key: proto.key })
            }
            KvCommandKind::KvUnknown => Err(LabError::invalid("kv command kind is unset")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn set_round_trips() {
        let command = KvCommand::set("k", "v");
        assert_eq!(KvCommand::decode(&command.encode()).unwrap(), command);
    }

    #[test]
    fn delete_round_trips() {
        let command = KvCommand::delete("k");
        assert_eq!(KvCommand::decode(&command.encode()).unwrap(), command);
    }

    #[test]
    fn unset_kind_is_rejected() {
        let command = LabCommand::new(KvCommandProto::default().encode_to_vec());
        assert!(KvCommand::decode(&command).is_err());
    }

    #[test]
    fn delete_with_value_is_rejected() {
        let proto = KvCommandProto {
            kind: KvCommandKind::KvDelete as i32,
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        };
        let command = LabCommand::new(proto.encode_to_vec());
        assert!(KvCommand::decode(&command).is_err());
    }

    #[test]
    fn corrupt_bytes_are_rejected() {
        assert!(KvCommand::decode(&LabCommand::new(vec![0xff])).is_err());
    }
}
