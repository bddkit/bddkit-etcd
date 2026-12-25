//! The steps: what the host is told about each, and the one check that needs
//! no connection. The index of a step in `ALL` is its identity, the `u32` the
//! host passes back, so the array grows by appending and the list, the specs
//! and the dispatch live in this one file.

use serde_json::{Value, json};

use crate::auth;
use crate::check;
use crate::expect;
use crate::lease;
use crate::node;
use crate::ops::Request;
use crate::reply;
use crate::txn;
use crate::watch;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Put,
    PutDocString,
    Get,
    DeleteKey,
    DeletePrefix,
    DeleteAll,
    Exists,
    Absent,
    HasValue,
    HasValueDoc,
    Matches,
    ContainsJson,
    EqualsJson,
    HasFields,
    Count,
    KeysBe,
    KeysContain,
    GetSerializable,
    Leader,
    NotLeader,
    Reached,
    ComputeHash,
    HashIs,
    AcceptPut,
    RefusePut,
    AcceptRead,
    AcceptReadSerializable,
    RefuseRead,
    RefuseReadSerializable,
    RefuseCompact,
    WatchKey,
    WatchPrefix,
    WatchKeyFrom,
    WatchPrefixFrom,
    WatchCancel,
    WatchedPut,
    WatchedDelete,
    WatchedCount,
    WatchedEvents,
    WatchResumed,
    WatchResumedTimes,
    LeaseGrant,
    LeaseKeep,
    LeaseStop,
    LeaseRevoke,
    PutLeased,
    LeaseAlive,
    LeaseExpired,
    LeaseAliveId,
    LeaseExpiredId,
    LeaseHolds,
    TxnCommit,
    TxnSucceeded,
    TxnFailed,
    TxnRefuse,
    GetAtRevision,
    Compact,
    RefuseReadAt,
    Authenticate,
    RefuseAuth,
}

/// In the order the host indexes them.
const ALL: [Step; 60] = [
    Step::Put,
    Step::PutDocString,
    Step::Get,
    Step::DeleteKey,
    Step::DeletePrefix,
    Step::DeleteAll,
    Step::Exists,
    Step::Absent,
    Step::HasValue,
    Step::HasValueDoc,
    Step::Matches,
    Step::ContainsJson,
    Step::EqualsJson,
    Step::HasFields,
    Step::Count,
    Step::KeysBe,
    Step::KeysContain,
    Step::GetSerializable,
    Step::Leader,
    Step::NotLeader,
    Step::Reached,
    Step::ComputeHash,
    Step::HashIs,
    Step::AcceptPut,
    Step::RefusePut,
    Step::AcceptRead,
    Step::AcceptReadSerializable,
    Step::RefuseRead,
    Step::RefuseReadSerializable,
    Step::RefuseCompact,
    Step::WatchKey,
    Step::WatchPrefix,
    Step::WatchKeyFrom,
    Step::WatchPrefixFrom,
    Step::WatchCancel,
    Step::WatchedPut,
    Step::WatchedDelete,
    Step::WatchedCount,
    Step::WatchedEvents,
    Step::WatchResumed,
    Step::WatchResumedTimes,
    Step::LeaseGrant,
    Step::LeaseKeep,
    Step::LeaseStop,
    Step::LeaseRevoke,
    Step::PutLeased,
    Step::LeaseAlive,
    Step::LeaseExpired,
    Step::LeaseAliveId,
    Step::LeaseExpiredId,
    Step::LeaseHolds,
    Step::TxnCommit,
    Step::TxnSucceeded,
    Step::TxnFailed,
    Step::TxnRefuse,
    Step::GetAtRevision,
    Step::Compact,
    Step::RefuseReadAt,
    Step::Authenticate,
    Step::RefuseAuth,
];

struct Spec {
    expression: &'static str,
    description: &'static str,
    /// The variables the step sets. Always declared, even when empty: a step
    /// that declares no effect is unknown to `doctor`.
    sets_vars: &'static [&'static str],
}

const NONE: &[&str] = &[];
const REVISION: &[&str] = &["etcd_revision"];
const DELETED: &[&str] = &["etcd_revision", "etcd_deleted"];
const HASH: &[&str] = &["{name}"];
const LEASE: &[&str] = &["etcd_lease_{name}"];
const TXN: &[&str] = &["etcd_txn_succeeded", "etcd_revision"];
const WATCH: &[&str] = &["etcd_watch_{name}_revision"];
const READ: &[&str] = &[
    "etcd_value",
    "etcd_create_revision",
    "etcd_mod_revision",
    "etcd_version",
    "etcd_lease",
    "etcd_revision",
];

impl Step {
    pub fn from_index(index: u32) -> Option<Self> {
        ALL.get(usize::try_from(index).ok()?).copied()
    }

    /// An assertion only reads, and the host may ask it again.
    pub fn is_assertion(self) -> bool {
        match self {
            Self::Put
            | Self::PutDocString
            | Self::Get
            | Self::DeleteKey
            | Self::DeletePrefix
            | Self::DeleteAll
            | Self::GetSerializable
            | Self::ComputeHash
            | Self::WatchKey
            | Self::WatchPrefix
            | Self::WatchKeyFrom
            | Self::WatchPrefixFrom
            | Self::WatchCancel
            | Self::LeaseGrant
            | Self::LeaseKeep
            | Self::LeaseStop
            | Self::LeaseRevoke
            | Self::PutLeased
            | Self::TxnCommit
            | Self::GetAtRevision
            | Self::Compact
            | Self::Authenticate => false,
            Self::Exists
            | Self::Absent
            | Self::HasValue
            | Self::HasValueDoc
            | Self::Matches
            | Self::ContainsJson
            | Self::EqualsJson
            | Self::HasFields
            | Self::Count
            | Self::KeysBe
            | Self::KeysContain
            | Self::Leader
            | Self::NotLeader
            | Self::Reached
            | Self::HashIs
            | Self::AcceptPut
            | Self::RefusePut
            | Self::AcceptRead
            | Self::AcceptReadSerializable
            | Self::RefuseRead
            | Self::RefuseReadSerializable
            | Self::RefuseCompact
            | Self::WatchedPut
            | Self::WatchedDelete
            | Self::WatchedCount
            | Self::WatchedEvents
            | Self::WatchResumed
            | Self::WatchResumedTimes
            | Self::LeaseAlive
            | Self::LeaseExpired
            | Self::LeaseAliveId
            | Self::LeaseExpiredId
            | Self::LeaseHolds
            | Self::TxnSucceeded
            | Self::TxnFailed
            | Self::TxnRefuse
            | Self::RefuseReadAt
            | Self::RefuseAuth => true,
        }
    }

    /// A negative assertion passes when something is absent or does not
    /// match. A step whose meaning depends on its argument (a count that may
    /// be 0) cannot be marked, and is not.
    pub fn is_negative(self) -> bool {
        match self {
            Self::Absent
            | Self::NotLeader
            | Self::LeaseExpired
            | Self::LeaseExpiredId
            | Self::TxnFailed => true,
            Self::Put
            | Self::PutDocString
            | Self::Get
            | Self::DeleteKey
            | Self::DeletePrefix
            | Self::DeleteAll
            | Self::GetSerializable
            | Self::ComputeHash
            | Self::WatchKey
            | Self::WatchPrefix
            | Self::WatchKeyFrom
            | Self::WatchPrefixFrom
            | Self::WatchCancel
            | Self::LeaseGrant
            | Self::LeaseKeep
            | Self::LeaseStop
            | Self::LeaseRevoke
            | Self::PutLeased
            | Self::TxnCommit
            | Self::GetAtRevision
            | Self::Compact
            | Self::Authenticate
            | Self::Exists
            | Self::HasValue
            | Self::HasValueDoc
            | Self::Matches
            | Self::ContainsJson
            | Self::EqualsJson
            | Self::HasFields
            | Self::Count
            | Self::KeysBe
            | Self::KeysContain
            | Self::Leader
            | Self::Reached
            | Self::HashIs
            | Self::AcceptPut
            | Self::RefusePut
            | Self::AcceptRead
            | Self::AcceptReadSerializable
            | Self::RefuseRead
            | Self::RefuseReadSerializable
            | Self::RefuseCompact
            | Self::WatchedPut
            | Self::WatchedDelete
            | Self::WatchedCount
            | Self::WatchedEvents
            | Self::WatchResumed
            | Self::WatchResumedTimes
            | Self::LeaseAlive
            | Self::LeaseAliveId
            | Self::LeaseHolds
            | Self::TxnSucceeded
            | Self::TxnRefuse
            | Self::RefuseReadAt
            | Self::RefuseAuth => false,
        }
    }

    /// The steps about logging in as another user, see `auth.rs`.
    pub fn is_auth(self) -> bool {
        matches!(self, Self::Authenticate | Self::RefuseAuth)
    }

    /// The steps about one node of a cluster, see `node.rs`.
    pub fn is_node(self) -> bool {
        matches!(
            self,
            Self::Leader | Self::NotLeader | Self::Reached | Self::ComputeHash | Self::HashIs
        )
    }

    /// The steps that expect the server to accept or refuse, see `expect.rs`.
    pub fn is_expect(self) -> bool {
        matches!(
            self,
            Self::AcceptPut
                | Self::RefusePut
                | Self::AcceptRead
                | Self::AcceptReadSerializable
                | Self::RefuseRead
                | Self::RefuseReadSerializable
                | Self::RefuseCompact
                | Self::RefuseReadAt
        )
    }

    /// The steps about named watches, see `watch.rs`.
    pub fn is_watch(self) -> bool {
        matches!(
            self,
            Self::WatchKey
                | Self::WatchPrefix
                | Self::WatchKeyFrom
                | Self::WatchPrefixFrom
                | Self::WatchCancel
                | Self::WatchedPut
                | Self::WatchedDelete
                | Self::WatchedCount
                | Self::WatchedEvents
                | Self::WatchResumed
                | Self::WatchResumedTimes
        )
    }

    /// The steps about leases, see `lease.rs`.
    pub fn is_lease(self) -> bool {
        matches!(
            self,
            Self::LeaseGrant
                | Self::LeaseKeep
                | Self::LeaseStop
                | Self::LeaseRevoke
                | Self::PutLeased
                | Self::LeaseAlive
                | Self::LeaseExpired
                | Self::LeaseAliveId
                | Self::LeaseExpiredId
                | Self::LeaseHolds
        )
    }

    /// The steps about transactions, see `txn.rs`.
    pub fn is_txn(self) -> bool {
        matches!(
            self,
            Self::TxnCommit | Self::TxnSucceeded | Self::TxnFailed | Self::TxnRefuse
        )
    }

    /// The assertions whose first argument is the one key they read.
    pub fn reads_one_key(self) -> bool {
        matches!(
            self,
            Self::Exists
                | Self::Absent
                | Self::HasValue
                | Self::HasValueDoc
                | Self::Matches
                | Self::ContainsJson
                | Self::EqualsJson
                | Self::HasFields
        )
    }

    fn spec(self) -> Spec {
        let (expression, description, sets_vars) = match self {
            Self::Put
            | Self::PutDocString
            | Self::Get
            | Self::DeleteKey
            | Self::DeletePrefix
            | Self::DeleteAll
            | Self::GetAtRevision
            | Self::Compact => self.action_spec(),
            Self::Exists => (
                r#"etcd key "{key}" should exist"#,
                "reads the key again on every attempt; passes when it exists",
                NONE,
            ),
            Self::Absent => (
                r#"etcd key "{key}" should not exist"#,
                "reads the key again on every attempt; passes when it does not exist",
                NONE,
            ),
            Self::HasValue => (
                r#"etcd key "{key}" should have value "{value}""#,
                "passes when the value of the key is exactly this text",
                NONE,
            ),
            Self::HasValueDoc => (
                r#"etcd key "{key}" should have value:"#,
                "passes when the value of the key is exactly the doc string below",
                NONE,
            ),
            Self::Matches => (
                r#"etcd key "{key}" value should match "{regex}""#,
                "passes when the value matches the regular expression (not anchored)",
                NONE,
            ),
            Self::ContainsJson => (
                r#"etcd key "{key}" value should contain JSON:"#,
                "passes when the JSON value contains the JSON of the doc string, matchers allowed",
                NONE,
            ),
            Self::EqualsJson => (
                r#"etcd key "{key}" value should equal JSON:"#,
                "passes when the JSON value equals the JSON of the doc string, matchers allowed",
                NONE,
            ),
            Self::HasFields => (
                r#"etcd key "{key}" should have:"#,
                "passes when the key has the version, create_revision, mod_revision and lease of a field / value table",
                NONE,
            ),
            Self::Count | Self::KeysBe | Self::KeysContain => self.range_spec(),
            Self::GetSerializable
            | Self::Leader
            | Self::NotLeader
            | Self::Reached
            | Self::ComputeHash
            | Self::HashIs => self.cluster_spec(),
            Self::AcceptPut
            | Self::RefusePut
            | Self::AcceptRead
            | Self::AcceptReadSerializable
            | Self::RefuseRead
            | Self::RefuseReadSerializable
            | Self::RefuseCompact
            | Self::RefuseReadAt => self.expect_spec(),
            Self::WatchKey
            | Self::WatchPrefix
            | Self::WatchKeyFrom
            | Self::WatchPrefixFrom
            | Self::WatchCancel
            | Self::WatchedPut
            | Self::WatchedDelete
            | Self::WatchedCount
            | Self::WatchedEvents
            | Self::WatchResumed
            | Self::WatchResumedTimes => self.watch_spec(),
            Self::LeaseGrant
            | Self::LeaseKeep
            | Self::LeaseStop
            | Self::LeaseRevoke
            | Self::PutLeased
            | Self::LeaseAlive
            | Self::LeaseExpired
            | Self::LeaseAliveId
            | Self::LeaseExpiredId
            | Self::LeaseHolds => self.lease_spec(),
            Self::TxnCommit | Self::TxnSucceeded | Self::TxnFailed | Self::TxnRefuse => {
                self.txn_spec()
            }
            Self::Authenticate | Self::RefuseAuth => self.auth_spec(),
        };
        Spec {
            expression,
            description,
            sets_vars,
        }
    }

    /// The actions on keys, kept apart so `spec` stays short.
    fn action_spec(self) -> (&'static str, &'static str, &'static [&'static str]) {
        match self {
            Self::Put => (
                r#"I put etcd key "{key}" with value "{value}""#,
                "writes a key and stores the revision of the response in etcd_revision",
                REVISION,
            ),
            Self::PutDocString => (
                r#"I put etcd key "{key}" with value:"#,
                "writes a key whose value is the doc string below, and stores the revision in etcd_revision",
                REVISION,
            ),
            Self::Get => (
                r#"I get etcd key "{key}""#,
                "reads a key (linearizable) into etcd_value and its revisions, version and lease; fails when the key does not exist",
                READ,
            ),
            Self::DeleteKey => (
                r#"I delete etcd key "{key}""#,
                "deletes a key and stores etcd_revision and the number of keys deleted in etcd_deleted",
                DELETED,
            ),
            Self::DeletePrefix => (
                r#"I delete etcd keys with prefix "{prefix}""#,
                "deletes every key under a prefix; an empty prefix is refused, it would delete the whole server",
                DELETED,
            ),
            Self::DeleteAll => (
                "I delete all etcd keys",
                "clears the whole server, with no awareness of files running in parallel",
                DELETED,
            ),
            Self::GetAtRevision => (
                r#"I get etcd key "{key}" at revision {rev:uint}"#,
                "reads a key as it was at this revision (linearizable), into the variables of I get (etcd_revision is the server's revision when it answered, the revision of the value is etcd_mod_revision); fails when the key did not exist then, and when the server refuses the revision (compacted or not reached yet: OutOfRange); revision 0 is refused, the server would read the latest",
                READ,
            ),
            Self::Compact => (
                "I compact etcd up to revision {rev:uint}",
                "compacts the server's history up to the revision, so an older revision can no longer be read, and stores the revision of the response in etcd_revision; not physical (no waiting for the backend); a revision already compacted or not reached yet fails as OutOfRange; it acts on every file that uses the server, so keep such files in a @serial chain",
                REVISION,
            ),
            _ => unreachable!("not an action on keys"),
        }
    }

    /// The assertions over a prefix, kept apart so `spec` stays short.
    fn range_spec(self) -> (&'static str, &'static str, &'static [&'static str]) {
        match self {
            Self::Count => (
                r#"there should be {n:uint} etcd keys with prefix "{prefix}""#,
                "passes when the server counts this many keys under the prefix",
                NONE,
            ),
            Self::KeysBe => (
                r#"etcd keys with prefix "{prefix}" should be:"#,
                "passes when the keys under the prefix are exactly those of a key / value table, in key order",
                NONE,
            ),
            Self::KeysContain => (
                r#"etcd keys with prefix "{prefix}" should contain:"#,
                "passes when every key of a key / value table is under the prefix",
                NONE,
            ),
            _ => unreachable!("not a prefix assertion"),
        }
    }

    /// The accept / refuse steps, kept apart so `spec` stays short.
    fn expect_spec(self) -> (&'static str, &'static str, &'static [&'static str]) {
        match self {
            Self::AcceptPut => (
                r#"etcd should accept a put of key "{key}" with value "{value}""#,
                "performs the put again on every attempt and passes once the server accepts it; an accepted put really writes, so under polling it may write more than once",
                NONE,
            ),
            Self::RefusePut => (
                r#"etcd should refuse a put of key "{key}" with "{code}""#,
                "puts an empty value again on every attempt and passes once the server refuses it with this gRPC code (a name as tonic spells it: PermissionDenied, Unavailable, ...); a failure on the client side is never a refusal, and a put the server accepts really writes",
                NONE,
            ),
            Self::AcceptRead => (
                r#"etcd should accept a read of key "{key}""#,
                "reads the key (linearizable) again on every attempt and passes once the server answers; a key that does not exist is an answer",
                NONE,
            ),
            Self::AcceptReadSerializable => (
                r#"etcd should accept a read of key "{key}" serializable"#,
                "reads the key from the node that answers, without asking the leader, and passes once it answers; a key that does not exist is an answer",
                NONE,
            ),
            Self::RefuseRead => (
                r#"etcd should refuse a read of key "{key}" with "{code}""#,
                "reads the key (linearizable) again on every attempt and passes once the server refuses it with this gRPC code (a name as tonic spells it: PermissionDenied, Unavailable, ...); a failure on the client side is never a refusal",
                NONE,
            ),
            Self::RefuseReadSerializable => (
                r#"etcd should refuse a read of key "{key}" serializable with "{code}""#,
                "reads the key without asking the leader again on every attempt and passes once the server refuses it with this gRPC code (a name as tonic spells it: PermissionDenied, Unavailable, ...); a failure on the client side is never a refusal",
                NONE,
            ),
            Self::RefuseCompact => (
                "etcd should refuse a compaction up to revision {rev:uint} with \"{code}\"",
                "compacts up to the revision again on every attempt and passes once the server refuses it with this gRPC code (a name as tonic spells it: PermissionDenied, Unavailable, ...); a compaction the server accepts really compacts, so keep such files in a @serial chain",
                NONE,
            ),
            Self::RefuseReadAt => (
                r#"etcd should refuse a read of key "{key}" at revision {rev:uint} with "{code}""#,
                "reads the key at the revision (linearizable) again on every attempt and passes once the server refuses it with this gRPC code (a name as tonic spells it: OutOfRange for a compacted or a future revision, ...); a failure on the client side is never a refusal; revision 0 is refused",
                NONE,
            ),
            _ => unreachable!("not an accept / refuse step"),
        }
    }

    /// The watch steps, kept apart so `spec` stays short.
    fn watch_spec(self) -> (&'static str, &'static str, &'static [&'static str]) {
        match self {
            Self::WatchKey => (
                r#"I watch etcd key "{key}" as "{name}""#,
                "opens a watch on a key and returns once the server has confirmed it, so a write in the next step is in the stream; the watch keeps every event, with the previous value, until the scenario ends; stores the revision of the confirmation in etcd_watch_<name>_revision",
                WATCH,
            ),
            Self::WatchPrefix => (
                r#"I watch etcd keys with prefix "{prefix}" as "{name}""#,
                "opens a watch on every key under a prefix; otherwise as I watch etcd key",
                WATCH,
            ),
            Self::WatchKeyFrom => (
                r#"I watch etcd key "{key}" as "{name}" from revision {rev:uint}"#,
                "opens a watch on a key that first replays the writes from this revision on; fails when the server has compacted it; otherwise as I watch etcd key",
                WATCH,
            ),
            Self::WatchPrefixFrom => (
                r#"I watch etcd keys with prefix "{prefix}" as "{name}" from revision {rev:uint}"#,
                "opens a watch on a prefix that first replays the writes from this revision on; fails when the server has compacted it; otherwise as I watch etcd key",
                WATCH,
            ),
            Self::WatchCancel => (
                r#"I cancel etcd watch "{name}""#,
                "stops a watch of this instance; what it received stays readable by the assertions until the scenario ends, and its name stays taken",
                NONE,
            ),
            Self::WatchedPut => (
                r#"etcd watch "{name}" should have received a PUT of "{key}" with value "{value}""#,
                "passes when any event of the watch's history is this PUT; reads what the watch has already collected, never the server",
                NONE,
            ),
            Self::WatchedDelete => (
                r#"etcd watch "{name}" should have received a DELETE of "{key}""#,
                "passes when any event of the watch's history is a DELETE of this key; reads what the watch has already collected, never the server",
                NONE,
            ),
            Self::WatchedCount => (
                r#"etcd watch "{name}" should have received {n:uint} events"#,
                "passes when the watch's history holds exactly this many events; not yet while it holds fewer, a failure once it holds more",
                NONE,
            ),
            Self::WatchedEvents => (
                r#"etcd watch "{name}" should have received events:"#,
                "passes when the watch's whole history, in order, is the rows of a table; the header picks the columns out of type (PUT or DELETE), key, value, prev_value (empty when the key had none), mod_revision and version; not yet while the history is a beginning of the rows, a failure once it differs from them",
                NONE,
            ),
            Self::WatchResumed => (
                r#"etcd watch "{name}" should have been resumed"#,
                "passes once the watch's stream broke (the node died, the leader was lost) and the server confirmed a new one, which the watch opens by itself from the revision after its last event, so no write of the gap is lost; not yet while it never broke, so a scenario cannot pass on a stream that never did",
                NONE,
            ),
            Self::WatchResumedTimes => (
                r#"etcd watch "{name}" should have been resumed {n:uint} times"#,
                "passes when the server confirmed exactly this many new streams; not yet while there are fewer, a failure once there are more",
                NONE,
            ),
            _ => unreachable!("not a watch step"),
        }
    }

    /// The lease steps, kept apart so `spec` stays short.
    fn lease_spec(self) -> (&'static str, &'static str, &'static [&'static str]) {
        match self {
            Self::LeaseGrant => (
                r#"I grant etcd lease "{name}" with TTL {seconds:uint} seconds"#,
                "grants a lease and stores its ID, in decimal, in etcd_lease_<name>; the name is taken until the scenario ends and belongs to this instance; the server may raise a TTL below its minimum",
                LEASE,
            ),
            Self::LeaseKeep => (
                r#"I keep etcd lease "{name}" alive"#,
                "sends a keepalive every third of the granted TTL until the scenario ends, I stop keeping it alive, or I revoke it; a stream that breaks is opened again by itself; fails when the lease is already gone",
                NONE,
            ),
            Self::LeaseStop => (
                r#"I stop keeping etcd lease "{name}" alive"#,
                "stops the keepalive of a lease, which then expires after its TTL; the lease keeps its name",
                NONE,
            ),
            Self::LeaseRevoke => (
                r#"I revoke etcd lease "{name}""#,
                "revokes a lease and deletes the keys attached to it, and stops its keepalive; the name stays known, so it should have expired afterwards",
                NONE,
            ),
            Self::PutLeased => (
                r#"I put etcd key "{key}" with value "{value}" under lease "{name}""#,
                "writes a key attached to a lease of this instance, and stores the revision of the response in etcd_revision; the key goes when the lease does",
                REVISION,
            ),
            Self::LeaseAlive => (
                r#"etcd lease "{name}" should be alive"#,
                "asks the server for the lease again on every attempt and passes until the server no longer has the lease (a lease with under a second left is still alive); a lease that is gone is final, it never comes back",
                NONE,
            ),
            Self::LeaseExpired => (
                r#"etcd lease "{name}" should have expired"#,
                "asks the server for the lease again on every attempt and passes once the server no longer has the lease (a TTL below zero, or a refusal that it was not found); not yet while it is alive",
                NONE,
            ),
            Self::LeaseAliveId => (
                "etcd lease with ID {id:uint} should be alive",
                "as the same step by name, for a lease of any instance or scenario, by the decimal ID",
                NONE,
            ),
            Self::LeaseExpiredId => (
                "etcd lease with ID {id:uint} should have expired",
                "as the same step by name, for a lease of any instance or scenario, by the decimal ID",
                NONE,
            ),
            Self::LeaseHolds => (
                r#"etcd lease "{name}" should hold {n:uint} keys"#,
                "asks the server which keys are attached to the lease on every attempt and passes when there are exactly this many; not yet while the count differs, a failure once the lease has expired",
                NONE,
            ),
            _ => unreachable!("not a lease step"),
        }
    }

    /// The transaction steps, kept apart so `spec` stays short.
    fn txn_spec(self) -> (&'static str, &'static str, &'static [&'static str]) {
        match self {
            Self::TxnCommit => (
                "I commit an etcd transaction:",
                "commits the doc string, written as `etcdctl txn` reads it (compares, an empty line, the operations on success, an empty line, the operations on failure), and stores whether the compares held in etcd_txn_succeeded (true or false) and the revision in etcd_revision; compares that do not hold are not a failure; what the operations returned is in the evidence; a <<name>> slot in a key, value, range end, number or lease ID takes the variable byte for byte; <<run_id>> and functions such as <<unique()>> are refused, set a variable to them first; <<null>> is not supported",
                TXN,
            ),
            Self::TxnSucceeded => (
                "the etcd transaction should have succeeded",
                "passes when the compares of the last transaction of the scenario on this instance held; reads what that step kept, sends no request",
                NONE,
            ),
            Self::TxnFailed => (
                "the etcd transaction should have failed",
                "passes when the compares of the last transaction of the scenario on this instance did not hold; reads what that step kept, sends no request",
                NONE,
            ),
            Self::TxnRefuse => (
                r#"etcd should refuse a transaction with "{code}":"#,
                "commits the doc string again on every attempt and passes once the server refuses it with this gRPC code (a name as tonic spells it: PermissionDenied, InvalidArgument, ...); a failure on the client side is never a refusal, and a transaction the server accepts really applies",
                NONE,
            ),
            _ => unreachable!("not a transaction step"),
        }
    }

    /// The login steps, kept apart so `spec` stays short.
    fn auth_spec(self) -> (&'static str, &'static str, &'static [&'static str]) {
        match self {
            Self::Authenticate => (
                r#"I authenticate to etcd as "{user}" with password "{password:secret}""#,
                "logs in as another user until the scenario ends: connects at once, and every later step of the instance goes through the new credentials; a refused password fails this step; watches and leases opened before keep the client they were opened with; the next scenario is back to the configured user",
                NONE,
            ),
            Self::RefuseAuth => (
                r#"etcd should refuse authentication as "{user}" with password "{password:secret}" with "{code}""#,
                "tries to log in again on every attempt and passes once the server refuses it with this gRPC code (a name as tonic spells it: InvalidArgument for etcd, Unauthenticated for some compatible servers); a failure on the client side is never a refusal; changes nothing for the steps that follow",
                NONE,
            ),
            _ => unreachable!("not a login step"),
        }
    }

    /// The steps of the cluster, kept apart so `spec` stays short.
    fn cluster_spec(self) -> (&'static str, &'static str, &'static [&'static str]) {
        match self {
            Self::GetSerializable => (
                r#"I get etcd key "{key}" serializable"#,
                "reads a key from the node that answers, without asking the leader (it may be stale); same variables and failures as I get etcd key",
                READ,
            ),
            Self::Leader => (
                "etcd node should be the leader",
                "passes when the node of the instance, which must have exactly one endpoint, leads the cluster",
                NONE,
            ),
            Self::NotLeader => (
                "etcd node should not be the leader",
                "passes when the node of the instance, which must have exactly one endpoint, does not lead the cluster",
                NONE,
            ),
            Self::Reached => (
                "etcd node should have reached revision {rev:uint}",
                "passes once the revision of the node, which must have exactly one endpoint, is at least this",
                NONE,
            ),
            Self::ComputeHash => (
                r#"I compute etcd hash at revision {rev:uint} as "{name}""#,
                "stores the HashKV hash of the node, which must have exactly one endpoint, at the revision in the variable; a compaction changes the hash of an older revision",
                HASH,
            ),
            Self::HashIs => (
                r#"etcd hash at revision {rev:uint} should be "{hash}""#,
                "passes when the HashKV hash of the node at the revision is this decimal number; not yet while the node has not reached the revision, a different hash is final (assuming no compaction between the two hashes)",
                NONE,
            ),
            _ => unreachable!("not a cluster step"),
        }
    }
}

/// The `bddkit_list_steps` reply.
pub fn list_json() -> String {
    let steps: Vec<Value> = ALL
        .iter()
        .map(|step| {
            let spec = step.spec();
            // The two that take a transaction read the doc string as written
            // and fill its slots themselves (`txn/parse.rs`).
            let raw = matches!(step, Step::TxnCommit | Step::TxnRefuse);
            json!({
                "wants_vars": raw,
                "raw_docstring": raw,
                "expression": spec.expression,
                "group": "etcd",
                "kind": if step.is_assertion() { "assertion" } else { "action" },
                "negative": step.is_negative(),
                "description": spec.description,
                "sets_vars": spec.sets_vars,
            })
        })
        .collect();
    Value::Array(steps).to_string()
}

pub const EMPTY_PREFIX: &str = "the prefix is empty, and its range is the whole keyspace; to clear the server write \"I delete all etcd keys\"";

/// `bddkit_validate_step`: what can be checked before the first request. A
/// value that holds a `<<slot>>` is accepted here, and refused by the step
/// itself if it ends up empty.
pub fn validate(index: u32, request: &str) -> String {
    let Some(step) = Step::from_index(index) else {
        return reply::err("unknown step", &[]);
    };
    let request: Value = match serde_json::from_str(request) {
        Ok(request) => request,
        Err(error) => return reply::err(format!("malformed request: {error}"), &[]),
    };
    if step == Step::DeletePrefix && request["args"][0] == "" {
        return reply::err(EMPTY_PREFIX, &[]);
    }
    if matches!(step, Step::GetAtRevision | Step::Compact) {
        // A compaction leaves the verdict on any revision to the server.
        let (at, parse): (_, fn(&str) -> _) = if step == Step::Compact {
            (0, crate::node::revision)
        } else {
            (1, crate::ops::read_revision)
        };
        let checked = Request::parse(&request.to_string())
            .and_then(|r| crate::ops::literal_revision(r.args.get(at), parse));
        if let Err(error) = checked {
            return reply::err(error, &[]);
        }
    }
    if step.is_expect() {
        let checked = Request::parse(&request.to_string()).and_then(|r| expect::validate(step, &r));
        if let Err(error) = checked {
            return reply::err(error, &[]);
        }
    } else if step.is_node() {
        let checked = Request::parse(&request.to_string()).and_then(|r| node::validate(step, &r));
        if let Err(error) = checked {
            return reply::err(error, &[]);
        }
    } else if step.is_watch() {
        let checked = Request::parse(&request.to_string()).and_then(|r| watch::validate(step, &r));
        if let Err(error) = checked {
            return reply::err(error, &[]);
        }
    } else if step.is_lease() {
        let checked = Request::parse(&request.to_string()).and_then(|r| lease::validate(step, &r));
        if let Err(error) = checked {
            return reply::err(error, &[]);
        }
    } else if step.is_txn() {
        let checked = Request::parse(&request.to_string()).and_then(|r| txn::validate(step, &r));
        if let Err(error) = checked {
            return reply::err(error, &[]);
        }
    } else if step.is_auth() {
        let checked = Request::parse(&request.to_string()).and_then(|r| auth::validate(step, &r));
        if let Err(error) = checked {
            return reply::err(error, &[]);
        }
    } else if step.is_assertion() {
        let checked =
            Request::parse(&request.to_string()).and_then(|parsed| check::validate(step, &parsed));
        if let Err(error) = checked {
            return reply::err(error, &[]);
        }
    }
    reply::ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_step_declares_only_etcd_variables_and_says_what_kind_it_is() {
        let steps: Vec<Value> = serde_json::from_str(&list_json()).expect("JSON");
        assert_eq!(steps.len(), ALL.len());
        for step in &steps {
            assert_eq!(step["group"], "etcd");
            let expression = step["expression"].as_str().expect("text");
            let kind = if expression.contains("should") {
                "assertion"
            } else {
                "action"
            };
            assert_eq!(step["kind"], kind, "{expression}");
            assert!(step["expression"].as_str().expect("text").contains("etcd"));
            for var in step["sets_vars"].as_array().expect("list") {
                let var = var.as_str().expect("text");
                // A variable the tester names is the value of a parameter.
                assert!(var.starts_with("etcd_") || var == "{name}", "{var}");
            }
        }
    }

    #[test]
    fn the_index_is_stable() {
        for (index, step) in ALL.iter().enumerate() {
            let found = Step::from_index(u32::try_from(index).expect("small")).expect("step");
            assert!(found == *step);
        }
        assert!(Step::from_index(60).is_none());
    }

    #[test]
    fn a_literal_revision_that_cannot_be_read_is_refused_before_the_first_request() {
        let check = |index, args: Value| -> Value {
            serde_json::from_str(&validate(index, &json!({"args": args}).to_string()))
                .expect("JSON")
        };
        let (get_at, compact, refuse_at) = (55, 56, 57);
        assert_eq!(check(get_at, json!(["/k", "0"]))["ok"], false);
        assert_eq!(check(get_at, json!(["/k", "<<r>>"]))["ok"], true);
        assert_eq!(check(get_at, json!(["/k", "5"]))["ok"], true);
        assert_eq!(
            check(refuse_at, json!(["/k", "0", "OutOfRange"]))["ok"],
            false
        );
        assert_eq!(
            check(refuse_at, json!(["/k", "5", "OutOfRange"]))["ok"],
            true
        );
        assert_eq!(check(compact, json!(["99999999999999999999"]))["ok"], false);
        assert_eq!(check(compact, json!(["<<r>>"]))["ok"], true);
        assert_eq!(check(compact, json!(["0"]))["ok"], true);
    }

    #[test]
    fn a_literal_empty_prefix_is_refused_and_a_slot_is_not() {
        let check = |index, args: Value| -> Value {
            serde_json::from_str(&validate(index, &json!({"args": args}).to_string()))
                .expect("JSON")
        };
        let prefix = 4;
        assert_eq!(check(prefix, json!([""]))["ok"], false);
        assert_eq!(check(prefix, json!(["<<p>>"]))["ok"], true);
        assert_eq!(check(prefix, json!(["/a/"]))["ok"], true);
        // Only the prefix step has this rule.
        assert_eq!(check(3, json!([""]))["ok"], true);
        assert_eq!(check(99, json!([]))["ok"], false);
    }
}
