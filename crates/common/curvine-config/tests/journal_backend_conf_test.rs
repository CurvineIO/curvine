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

use curvine_config::{JournalBackend, JournalConf};

#[test]
fn journal_backend_defaults_to_openraft_and_parses_by_name() {
    let conf = JournalConf::default();
    assert_eq!(conf.backend, JournalBackend::OpenRaft);

    let conf: JournalConf = toml::from_str("").unwrap();
    assert_eq!(conf.backend, JournalBackend::OpenRaft);

    let conf: JournalConf = toml::from_str(r#"backend = "openraft""#).unwrap();
    assert_eq!(conf.backend, JournalBackend::OpenRaft);

    let conf: JournalConf = toml::from_str(r#"backend = "open_raft""#).unwrap();
    assert_eq!(conf.backend, JournalBackend::OpenRaft);

    let conf: JournalConf = toml::from_str(r#"backend = "raft-rs""#).unwrap();
    assert_eq!(conf.backend, JournalBackend::RaftRs);

    let conf: JournalConf = toml::from_str(r#"backend = "raft_rs""#).unwrap();
    assert_eq!(conf.backend, JournalBackend::RaftRs);
}

#[test]
fn unknown_journal_backend_is_rejected() {
    assert!(toml::from_str::<JournalConf>(r#"backend = "raft""#).is_err());
}
