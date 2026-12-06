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

//! Real TCP + RocksDB + checkpoint download across three isolated processes.
//! No Kubernetes, remote hosts, fixed ports or shared application stores.
#![cfg(target_os = "linux")]

use curvine_raft::conf::JournalConf;
use curvine_raft::proto::raft::{AppliedIndex, FsmState, SnapshotData};
use curvine_raft::raft::storage::{AppStorage, ApplyMsg, LogStorage, RocksLogStorage};
use curvine_raft::raft::{
    RaftClient, RaftError, RaftJournal, RaftPeer, RaftResult, RaftUtils, RoleMonitor,
};
use curvine_raft::rocksdb::{DBConf, DBEngine};
use curvine_raft::utils::SerdeUtils;
use curvine_runtime::common::{Logger, Utils};
use curvine_runtime::runtime::RpcRuntime;
use prost::Message;
use raft::eraftpb::Entry;
use raft::{StateRole, Storage};
use serde_json::{json, Value};
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone)]
struct DiskApp {
    db: Arc<Mutex<DBEngine>>,
    log: RocksLogStorage,
    id: u64,
    root: PathBuf,
}

impl DiskApp {
    fn entry(&self, entry: Entry) -> RaftResult<()> {
        let db = self.db.lock().unwrap();
        if !entry.data.is_empty() {
            let (k, v): (String, String) = SerdeUtils::deserialize(&entry.data)?;
            db.put(k.as_bytes(), v.as_bytes())?;
        }
        let applied = AppliedIndex {
            index: entry.index,
            term: entry.term,
            ..Default::default()
        };
        let state = FsmState {
            applied: applied.clone(),
            ufs_applied: applied,
        };
        db.put(b"fsm", state.encode_to_vec())?;
        Ok(())
    }

    fn values(&self) -> Vec<Option<String>> {
        let db = self.db.lock().unwrap();
        (0..32)
            .map(|i| {
                db.get(format!("k{i}"))
                    .unwrap()
                    .map(|v| String::from_utf8(v).unwrap())
            })
            .collect()
    }
}

impl AppStorage for DiskApp {
    async fn apply(&self, _: bool, msg: ApplyMsg) -> RaftResult<()> {
        if let ApplyMsg::Scan(applied) = msg {
            let commit = self.log.hard_state().commit;
            if applied.index < commit {
                for e in self.log.scan_entries(applied.index + 1, commit + 1)? {
                    self.entry(e)?;
                }
            }
            return Ok(());
        }
        let (entry, ack) = msg.into_entry_with_ack()?;
        let result = self.entry(entry);
        if let Some(tx) = ack {
            let _ = tx.send(result);
            Ok(())
        } else {
            result
        }
    }
    fn get_fsm_state(&self) -> FsmState {
        self.db
            .lock()
            .unwrap()
            .get(b"fsm")
            .unwrap()
            .map(|v| FsmState::decode(v.as_slice()).unwrap())
            .unwrap_or_default()
    }
    async fn reset(&self) -> RaftResult<()> {
        // Drop derived state only; apply(Scan(...)) replays the journal from
        // its first index.
        let db = self.db.lock().unwrap();
        let keys: Vec<Vec<u8>> = db
            .scan(DBConf::DEFAULT_FAMILY)?
            .filter_map(|kv| kv.ok())
            .map(|(k, _)| k.to_vec())
            .collect();
        for key in keys {
            db.delete(key)?;
        }
        Ok(())
    }
    async fn role_change(&self, _: StateRole) -> RaftResult<()> {
        Ok(())
    }
    async fn create_snapshot(&self) -> RaftResult<SnapshotData> {
        let state = self.get_fsm_state();
        let db = self.db.lock().unwrap();
        let dir = db.create_checkpoint(state.applied.index)?;
        RaftUtils::create_file_snapshot(dir, self.id, state)
    }
    async fn apply_snapshot(&self, snapshot: SnapshotData) -> RaftResult<()> {
        if let Some(files) = snapshot.files_data {
            if self.root.join("fail-snapshot").exists() {
                return Err(RaftError::other(
                    "injected application snapshot failure".into(),
                ));
            }
            // Pause after journal snapshot persistence but before application
            // restore, to crash at a real recovery boundary.
            if self.root.join("pause-snapshot").exists() {
                fs::write(self.root.join("snapshot-waiting"), b"")?;
                while self.root.join("pause-snapshot").exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            let mut db = self.db.lock().unwrap();
            RaftUtils::apply_rocks_snapshot(&mut db, &files)?;
            db.put(b"fsm", snapshot.fsm_state.encode_to_vec())?;
        }
        Ok(())
    }
    fn snapshot_dir(&self, id: u64) -> RaftResult<String> {
        Ok(self.db.lock().unwrap().get_checkpoint_path(id))
    }
}

fn atomic_json(path: &Path, value: Value) {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, serde_json::to_vec(&value).unwrap()).unwrap();
    fs::rename(tmp, path).unwrap();
}

#[test]
#[ignore = "child process entrypoint; launched only by three_process_empty_member_recovery"]
fn recovery_process() {
    let Ok(root) = std::env::var("CURVINE_RECOVERY_TEST_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let conf: JournalConf =
        serde_json::from_slice(&fs::read(root.join("conf.json")).unwrap()).unwrap();
    let id: u64 = std::env::var("CURVINE_RECOVERY_TEST_ID")
        .unwrap()
        .parse()
        .unwrap();
    Logger::default();
    let rt = conf.create_runtime();
    let log = RocksLogStorage::from_conf(&conf, false);
    let app = DiskApp {
        db: Arc::new(Mutex::new(
            DBEngine::from_dir(root.join("meta").to_str().unwrap(), false).unwrap(),
        )),
        log: log.clone(),
        id,
        root: root.clone(),
    };
    let monitor = RoleMonitor::new();
    let ctl = monitor.read_ctl();
    let journal = RaftJournal::new(rt.clone(), log.clone(), app.clone(), conf.clone(), monitor);
    rt.block_on(journal.run()).unwrap();
    let client = RaftClient::from_conf(rt.clone(), &conf);
    let mut done = 0;
    let deadline = Instant::now() + Duration::from_secs(180);
    while Instant::now() < deadline {
        if let Ok(bytes) = fs::read(root.join("command.json")) {
            let cmd: Value = serde_json::from_slice(&bytes).unwrap();
            let seq = cmd["seq"].as_u64().unwrap();
            if seq > done {
                if cmd["kind"] == "write" {
                    for i in cmd["start"].as_u64().unwrap()..cmd["end"].as_u64().unwrap() {
                        let bytes =
                            SerdeUtils::serialize(&(format!("k{i}"), format!("v{i}"))).unwrap();
                        rt.block_on(client.send_propose(bytes)).unwrap();
                    }
                } else if cmd["kind"] == "snapshot" || cmd["kind"] == "snapshot-keep-log" {
                    let mut snapshot = rt.block_on(app.create_snapshot()).unwrap();
                    // `start` holds the UFS replay lag recorded in the
                    // snapshot: the entries above it are not in the checkpoint.
                    snapshot.fsm_state.ufs_applied.index -= cmd["start"].as_u64().unwrap();
                    let compact = snapshot.fsm_state.compact();
                    log.create_snapshot(snapshot).unwrap();
                    // Compact the store directly (not LogStorage::compact):
                    // this command builds the "log already trimmed"
                    // precondition the recovery assertions need, while the
                    // retention window applied on the production compact path
                    // is covered by unit tests.
                    // `snapshot-keep-log` leaves the log whole, so a member
                    // that cannot use the snapshot can still replicate it.
                    if cmd["kind"] == "snapshot" {
                        log.write().compact(compact).unwrap();
                    }
                }
                done = seq;
            }
        }
        let hs = log.hard_state();
        let snapshot = log.latest_snapshot().unwrap().map(|s| {
            let data = SnapshotData::decode(s.data.as_ref()).unwrap();
            let (index, ufs) = (s.get_metadata().index, data.fsm_state.ufs_applied.index);
            // Entries the snapshot covers above its UFS watermark, as UFS
            // replay would read them.
            let owed = log.scan_entries(ufs + 1, index + 1).unwrap().len();
            json!({"node": data.node_id, "dir": data.data_dir(), "index": index, "ufs": ufs, "owed": owed})
        });
        atomic_json(
            &root.join("status.json"),
            json!({
                "role": ctl.state::<i8>(), "term": hs.term, "commit": hs.commit,
                "applied": app.get_fsm_state().applied.index, "first": log.first_index().unwrap(),
                "snapshot": snapshot,
                "values": app.values(), "done": done,
            }),
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

struct Cluster {
    root: PathBuf,
    conf: Vec<JournalConf>,
    children: Vec<Option<Child>>,
    seq: u64,
}

impl Cluster {
    fn new(seed_from_peers: bool) -> Self {
        let root = std::env::temp_dir().join(format!("curvine-1718-rpc-{}", Utils::rand_id()));
        fs::create_dir_all(&root).unwrap();
        // Hold all reservations until every address has been chosen.
        let ports: Vec<_> = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers: Vec<_> = ports
            .iter()
            .enumerate()
            .map(|(i, l)| RaftPeer::new(i as u64 + 1, "127.0.0.1", l.local_addr().unwrap().port()))
            .collect();
        let conf = peers
            .iter()
            .enumerate()
            .map(|(i, peer)| JournalConf {
                hostname: "127.0.0.1".into(),
                rpc_port: peer.port,
                journal_addrs: peers.clone(),
                journal_dir: root
                    .join(format!("n{}/journal", i + 1))
                    .to_str()
                    .unwrap()
                    .into(),
                io_threads: 1,
                worker_threads: 2,
                raft_tick_interval_ms: 50,
                raft_heartbeat_tick: 2,
                raft_election_tick: 40,
                raft_min_election_ticks: 40,
                raft_max_election_ticks: 60,
                snapshot_interval: "1h".into(),
                snapshot_entries: 1_000_000,
                snapshot_seed_from_peers: seed_from_peers,
                conn_timeout_ms: 500,
                io_timeout_ms: 2000,
                ..Default::default()
            })
            .collect();
        Self {
            root,
            conf,
            children: (0..3).map(|_| None).collect(),
            seq: 0,
        }
    }
    fn dir(&self, i: usize) -> PathBuf {
        self.root.join(format!("n{}", i + 1))
    }
    fn start(&mut self, i: usize, recovery: bool) {
        let root = self.dir(i);
        fs::create_dir_all(&root).unwrap();
        let _ = fs::remove_file(root.join("status.json"));
        let _ = fs::remove_file(root.join("command.json"));
        self.conf[i].recover_from_peers = recovery.then_some((i + 1) as u64);
        fs::write(
            root.join("conf.json"),
            serde_json::to_vec(&self.conf[i]).unwrap(),
        )
        .unwrap();
        let out = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.join("process.log"))
            .unwrap();
        self.children[i] = Some(
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "recovery_process", "--nocapture"])
                .env("CURVINE_RECOVERY_TEST_ROOT", &root)
                .env("CURVINE_RECOVERY_TEST_ID", (i + 1).to_string())
                .stdout(Stdio::from(out.try_clone().unwrap()))
                .stderr(Stdio::from(out))
                .spawn()
                .unwrap(),
        );
    }
    fn stop(&mut self, i: usize) {
        if let Some(mut child) = self.children[i].take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
    fn status(&self, i: usize) -> Value {
        fs::read(self.dir(i).join("status.json"))
            .ok()
            .and_then(|v| serde_json::from_slice(&v).ok())
            .unwrap_or(Value::Null)
    }
    fn wait(&mut self, label: &str, predicate: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(35);
        while Instant::now() < deadline {
            for child in self.children.iter_mut().flatten() {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "child exited; evidence: {}",
                    self.root.display()
                );
            }
            if predicate(self) {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!(
            "{label} timed out; status={:?}; evidence={}",
            (0..3).map(|i| self.status(i)).collect::<Vec<_>>(),
            self.root.display()
        );
    }
    fn command(&mut self, node: usize, kind: &str, start: u64, end: u64) {
        self.seq += 1;
        let seq = self.seq;
        atomic_json(
            &self.dir(node).join("command.json"),
            json!({"seq":seq,"kind":kind,"start":start,"end":end}),
        );
        self.wait(kind, |c| c.status(node)["done"] == seq);
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        for i in 0..3 {
            self.stop(i);
        }
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

// Covers the raft snapshot path (MsgSnapshot from the leader); seeding from a
// peer snapshot at startup is off here and covered below.
#[test]
fn three_process_empty_member_recovery() {
    let mut c = Cluster::new(false);
    for i in 0..3 {
        c.start(i, false);
    }
    c.wait("elect leader", |c| {
        (0..3).filter(|&i| c.status(i)["role"] == 1).count() == 1
    });
    let leader = (0..3).find(|&i| c.status(i)["role"] == 1).unwrap();
    let victim = (leader + 1) % 3;
    c.command(leader, "write", 0, 24);
    c.wait("initial catchup", |c| {
        (0..3).all(|i| c.status(i)["values"][23] == "v23")
    });
    let expected = json!((0..32)
        .map(|i| (i < 24).then(|| format!("v{i}")))
        .collect::<Vec<_>>());
    c.wait("all initial values", |c| {
        (0..3).all(|i| c.status(i)["values"] == expected)
    });
    let term = c.status(leader)["term"].clone();
    let commit = c.status(leader)["commit"].clone();
    for compact in [false, true] {
        if compact {
            c.command(leader, "snapshot", 0, 0);
            assert!(
                c.status(leader)["first"].as_u64().unwrap() > 1,
                "must exercise the snapshot path"
            );
        }
        c.stop(victim);
        // Only the test victim's dedicated directories are removed.
        fs::remove_dir_all(c.dir(victim).join("meta")).unwrap();
        fs::remove_dir_all(c.dir(victim).join("journal")).unwrap();
        if compact {
            fs::write(c.dir(victim).join("pause-snapshot"), b"").unwrap();
        }
        c.start(victim, true);
        if compact {
            c.wait("snapshot apply paused", |c| {
                c.dir(victim).join("snapshot-waiting").exists() && c.status(victim)["role"] == 0
            });
            assert!(c
                .dir(victim)
                .join("journal/member-recovery-in-progress")
                .exists());
            assert_eq!(
                c.status(victim)["applied"],
                0,
                "must not publish in-memory snapshot progress"
            );
            c.stop(victim);
            fs::remove_file(c.dir(victim).join("pause-snapshot")).unwrap();
            // The persisted marker, not the flag, must keep this restart from
            // voting/campaigning until the local snapshot is installed.
            c.start(victim, false);
        }
        c.wait("empty member recovery", |c| {
            let state = c.status(victim);
            state["role"] == 2
                && state["applied"] == commit
                && state["commit"] == commit
                && state["values"] == expected
        });
        assert!(!c
            .dir(victim)
            .join("journal/member-recovery-in-progress")
            .exists());
        assert_eq!(c.status(leader)["role"], 1);
        assert_eq!(
            c.status(leader)["term"],
            term,
            "leader must not change to trigger recovery"
        );
        if compact {
            let snapshot = c.status(victim)["snapshot"].clone();
            assert_eq!(snapshot["node"], (victim + 1) as u64);
            assert!(snapshot["dir"]
                .as_str()
                .unwrap()
                .starts_with(c.dir(victim).to_str().unwrap()));
        }
        // Real process restart using the recovered local stores, recovery disabled.
        c.stop(victim);
        c.start(victim, false);
        c.wait("normal restart", |c| {
            c.status(victim)["role"] == 2
                && c.status(victim)["applied"] == commit
                && c.status(victim)["values"] == expected
        });
    }
    // Fail the actual application restore after the log snapshot was saved.
    // Raft must stop without publishing Follower readiness or deleting the
    // recovery marker. A same-version restart retries the local checkpoint.
    c.stop(victim);
    fs::remove_dir_all(c.dir(victim).join("meta")).unwrap();
    fs::remove_dir_all(c.dir(victim).join("journal")).unwrap();
    fs::write(c.dir(victim).join("fail-snapshot"), b"").unwrap();
    c.start(victim, true);
    c.wait("failed snapshot stops Raft", |c| {
        c.status(victim)["role"] == 3
    });
    assert_eq!(c.status(victim)["applied"], 0);
    assert!(c
        .dir(victim)
        .join("journal/member-recovery-in-progress")
        .exists());
    c.stop(victim);
    fs::remove_file(c.dir(victim).join("fail-snapshot")).unwrap();
    c.start(victim, false);
    c.wait("retry failed snapshot", |c| {
        c.status(victim)["role"] == 2
            && c.status(victim)["applied"] == commit
            && c.status(victim)["values"] == expected
    });
    assert!(!c
        .dir(victim)
        .join("journal/member-recovery-in-progress")
        .exists());
    c.command(leader, "write", 24, 32);
    c.wait("writes after recovery", |c| {
        let expected = json!((0..32).map(|i| format!("v{i}")).collect::<Vec<_>>());
        (0..3).all(|i| c.status(i)["values"] == expected)
    });
    assert_eq!(c.status(leader)["term"], term);
}

// A wiped member installs the leader's snapshot before it starts raft, copies
// the entries the snapshot still owes to UFS replay, then catches up from the
// log. The leader's log is compacted, so a member replicating from index 1
// cannot catch up, and the raft snapshot path would not carry the owed
// entries: only seeding reaches the end state checked here.
#[test]
fn three_process_empty_member_seeds_from_a_peer_snapshot() {
    const UFS_LAG: u64 = 5;
    let mut c = Cluster::new(true);
    for i in 0..3 {
        c.start(i, false);
    }
    c.wait("elect leader", |c| {
        (0..3).filter(|&i| c.status(i)["role"] == 1).count() == 1
    });
    let leader = (0..3).find(|&i| c.status(i)["role"] == 1).unwrap();
    let victim = (leader + 1) % 3;
    c.command(leader, "write", 0, 24);
    c.wait("initial catchup", |c| {
        (0..3).all(|i| c.status(i)["values"][23] == "v23")
    });
    c.command(leader, "snapshot", UFS_LAG, 0);
    let snapshot = c.status(leader)["snapshot"].clone();
    let index = snapshot["index"].as_u64().unwrap();
    assert_eq!(snapshot["ufs"].as_u64().unwrap(), index - UFS_LAG);
    assert!(
        c.status(leader)["first"].as_u64().unwrap() > 1,
        "the log must be compacted"
    );
    // Entries after the snapshot, which only the log carries.
    c.command(leader, "write", 24, 28);
    let commit = c.status(leader)["commit"].clone();
    let term = c.status(leader)["term"].clone();

    c.stop(victim);
    fs::remove_dir_all(c.dir(victim).join("meta")).unwrap();
    fs::remove_dir_all(c.dir(victim).join("journal")).unwrap();
    c.start(victim, false);
    let expected = json!((0..32)
        .map(|i| (i < 28).then(|| format!("v{i}")))
        .collect::<Vec<_>>());
    c.wait("seeded member catches up", |c| {
        let state = c.status(victim);
        state["role"] == 2
            && state["applied"] == commit
            && state["commit"] == commit
            && state["values"] == expected
    });
    let seeded = c.status(victim)["snapshot"].clone();
    assert_eq!(seeded["index"].as_u64().unwrap(), index);
    assert_eq!(seeded["ufs"].as_u64().unwrap(), index - UFS_LAG);
    assert_eq!(
        seeded["owed"].as_u64().unwrap(),
        UFS_LAG,
        "the entries UFS replay owes must be on the seeded member"
    );
    assert_eq!(seeded["node"], (victim + 1) as u64);
    assert!(seeded["dir"]
        .as_str()
        .unwrap()
        .starts_with(c.dir(victim).to_str().unwrap()));
    assert!(!c
        .dir(victim)
        .join("journal/member-recovery-in-progress")
        .exists());
    assert_eq!(c.status(leader)["role"], 1);
    assert_eq!(c.status(leader)["term"], term);

    c.command(leader, "write", 28, 32);
    c.wait("writes after seeding", |c| {
        let expected = json!((0..32).map(|i| format!("v{i}")).collect::<Vec<_>>());
        (0..3).all(|i| c.status(i)["values"] == expected)
    });

    // The RPC that served the owed entries, as a peer can call it: the byte
    // budget is applied to the reply, and an inverted range is refused rather
    // than reaching the log store.
    let rt = c.conf[victim].create_runtime();
    let client = RaftClient::from_conf(rt.clone(), &c.conf[victim]);
    let peer = (leader + 1) as u64;
    let (low, high) = (index - UFS_LAG + 1, index + 1);
    let all = rt
        .block_on(client.read_entries(peer, low, high, u64::MAX))
        .unwrap();
    assert_eq!(
        all.iter().map(|e| e.index).collect::<Vec<_>>(),
        (low..high).collect::<Vec<_>>()
    );
    let two = (all[0].encoded_len() + all[1].encoded_len()) as u64;
    let page = rt
        .block_on(client.read_entries(peer, low, high, two))
        .unwrap();
    assert_eq!(page, all[..2]);
    for (low, high) in [(high, low), (low, low)] {
        let error = rt
            .block_on(client.read_entries(peer, low, high, u64::MAX))
            .unwrap_err();
        assert!(error.to_string().contains("empty entry range"), "{error}");
    }
}

// Seeding fails after the owed entries were copied: the snapshot's files are
// gone from the member that registered it. The entries written first must not
// get in the way of what follows: the member, already in member recovery and
// restarted in the middle of it, replicates the whole log from the leader and
// leaves recovery.
#[test]
fn three_process_failed_seed_falls_back_to_log_replication() {
    const UFS_LAG: u64 = 5;
    let mut c = Cluster::new(true);
    for i in 0..3 {
        c.start(i, false);
    }
    c.wait("elect leader", |c| {
        (0..3).filter(|&i| c.status(i)["role"] == 1).count() == 1
    });
    let leader = (0..3).find(|&i| c.status(i)["role"] == 1).unwrap();
    let victim = (leader + 1) % 3;
    c.command(leader, "write", 0, 24);
    c.wait("initial catchup", |c| {
        (0..3).all(|i| c.status(i)["values"][23] == "v23")
    });
    c.command(leader, "snapshot-keep-log", UFS_LAG, 0);
    let snapshot = c.status(leader)["snapshot"].clone();
    assert_eq!(snapshot["owed"].as_u64().unwrap(), UFS_LAG);
    assert_eq!(c.status(leader)["first"].as_u64().unwrap(), 1);
    c.command(leader, "write", 24, 28);
    let commit = c.status(leader)["commit"].clone();
    let term = c.status(leader)["term"].clone();

    c.stop(victim);
    fs::remove_dir_all(c.dir(victim).join("meta")).unwrap();
    fs::remove_dir_all(c.dir(victim).join("journal")).unwrap();
    // The leader still reports the snapshot, but can no longer serve it.
    fs::remove_dir_all(snapshot["dir"].as_str().unwrap()).unwrap();
    c.start(victim, false);
    // Recovery was not requested in the configuration: only a seeding attempt
    // that found the leader's snapshot writes the marker.
    c.wait("seeding enters member recovery", |c| {
        c.dir(victim)
            .join("journal/member-recovery-in-progress")
            .exists()
    });
    assert!(c.status(victim).is_null(), "raft must not have started");
    // Kill the member while it retries, and read its store: the owed entries
    // are already there, outside any log range, and no snapshot is registered.
    std::thread::sleep(Duration::from_secs(2));
    c.stop(victim);
    {
        let store = RocksLogStorage::from_conf(&c.conf[victim], false);
        let (index, ufs) = (
            snapshot["index"].as_u64().unwrap(),
            snapshot["ufs"].as_u64().unwrap(),
        );
        assert_eq!(
            store.scan_entries(ufs + 1, index + 1).unwrap().len() as u64,
            UFS_LAG,
            "the owed entries are copied before the snapshot is downloaded"
        );
        assert_eq!(store.last_index().unwrap(), 0);
        assert!(store.latest_snapshot().unwrap().is_none());
    }
    // The restart finds those entries and the marker, and still gets through.
    c.start(victim, false);
    let expected = json!((0..32)
        .map(|i| (i < 28).then(|| format!("v{i}")))
        .collect::<Vec<_>>());
    c.wait("member catches up from the log", |c| {
        let state = c.status(victim);
        state["role"] == 2
            && state["applied"] == commit
            && state["commit"] == commit
            && state["values"] == expected
    });
    let state = c.status(victim);
    assert!(state["snapshot"].is_null(), "seeding must have given up");
    assert_eq!(state["first"].as_u64().unwrap(), 1);
    assert!(!c
        .dir(victim)
        .join("journal/member-recovery-in-progress")
        .exists());
    assert_eq!(c.status(leader)["role"], 1);
    assert_eq!(c.status(leader)["term"], term);

    c.command(leader, "write", 28, 32);
    c.wait("writes after fallback", |c| {
        let expected = json!((0..32).map(|i| format!("v{i}")).collect::<Vec<_>>());
        (0..3).all(|i| c.status(i)["values"] == expected)
    });
}
