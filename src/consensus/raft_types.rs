use std::fmt;

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::consensus::{ApplyResult, Command};
use crate::error::RetcdError;
use crate::proto::etcdserverpb::{
    LeaseLeasesResponse, LeaseTimeToLiveResponse, Member, RangeRequest, RangeResponse,
    ResponseHeader,
};

/// Compact, zero-JSON-expansion binary codec for Raft logs and peer RPC payloads.
pub mod bin_codec {
    use super::{DeserializeOwned, Serialize};

    #[inline]
    pub fn encode<T: Serialize>(val: &T) -> std::result::Result<Vec<u8>, bincode::Error> {
        bincode::serialize(val)
    }

    #[inline]
    pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> std::result::Result<T, bincode::Error> {
        bincode::deserialize(bytes)
    }
}

pub mod prost_serde {
    use std::cell::RefCell;
    use std::fmt;
    use std::marker::PhantomData;
    use prost::Message;
    use serde::{Deserializer, Serializer, de::Visitor};

    thread_local! {
        static PROST_SCRATCH: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(512));
    }

    /// Zero-intermediate-allocation prost deserializer: decodes directly from borrowed byte slices!
    struct ProstVisitor<M>(PhantomData<M>);
    impl<'de, M: Message + Default> Visitor<'de> for ProstVisitor<M> {
        type Value = M;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("raw protobuf bytes") }
        #[inline]
        fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
            M::decode(v).map_err(serde::de::Error::custom)
        }
        #[inline]
        fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
            M::decode(v.as_slice()).map_err(serde::de::Error::custom)
        }
    }

    pub fn serialize<M: Message, S: Serializer>(m: &M, s: S) -> Result<S::Ok, S::Error> {
        PROST_SCRATCH.with(|cell| {
            let mut buf = cell.borrow_mut();
            buf.clear();
            m.encode(&mut *buf).map_err(serde::ser::Error::custom)?;
            let res = s.serialize_bytes(&buf);
            if buf.capacity() > 64 * 1024 { buf.shrink_to(4096); }
            res
        })
    }

    #[inline]
    pub fn deserialize<'de, M: Message + Default, D: Deserializer<'de>>(d: D) -> Result<M, D::Error> {
        d.deserialize_bytes(ProstVisitor(PhantomData))
    }
}

pub mod prost_vec_serde {
    use prost::Message;
    use serde::{Deserializer, Serializer, ser::SerializeSeq};

    struct ByteWrapper<M>(M);
    impl<M: Message> serde::Serialize for ByteWrapper<&M> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            super::prost_serde::serialize(self.0, s)
        }
    }
    impl<'de, M: Message + Default> serde::Deserialize<'de> for ByteWrapper<M> {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            super::prost_serde::deserialize(d).map(ByteWrapper)
        }
    }

    pub fn serialize<M: Message, S: Serializer>(ms: &[M], s: S) -> Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(Some(ms.len()))?;
        for m in ms { seq.serialize_element(&ByteWrapper(m))?; }
        seq.end()
    }
    pub fn deserialize<'de, M: Message + Default, D: Deserializer<'de>>(d: D) -> Result<Vec<M>, D::Error> {
        let wrapped: Vec<ByteWrapper<M>> = serde::Deserialize::deserialize(d)?;
        Ok(wrapped.into_iter().map(|w| w.0).collect())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetcdNode {
    pub name: String,
    pub peer_urls: Vec<String>,
    pub client_urls: Vec<String>,
}

impl RetcdNode {
    pub fn primary_peer_url(&self) -> Option<&str> {
        self.peer_urls.first().map(String::as_str)
    }
}

impl fmt::Display for RetcdNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RetcdNode({}, {:?})", self.name, self.peer_urls)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftResponse {
    Applied(Result<ApplyResult, RetcdError>),
    Blank,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterAdminRequest {
    MemberAdd { peer_urls: Vec<String>, is_learner: bool },
    MemberRemove { id: u64 },
    MemberUpdate { id: u64, peer_urls: Vec<String> },
    MemberPromote { id: u64 },
    MoveLeader { target_id: u64 },
    AnnounceClientUrls { id: u64, client_urls: Vec<String> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterAdminResponse {
    MemberAdd {
        #[serde(with = "prost_serde")]
        added: Member,
        #[serde(with = "prost_vec_serde")]
        members: Vec<Member>,
    },
    Members(#[serde(with = "prost_vec_serde")] Vec<Member>),
    MoveLeader,
    Ack,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ForwardRequest {
    Propose(Command),
    Range(#[serde(with = "prost_serde")] RangeRequest),
    ReadIndex,
    LeaseRenew(i64),
    LeaseTtl { id: i64, keys: bool },
    LeaseLeases,
    Admin(ClusterAdminRequest),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ForwardResponse {
    Propose(ApplyResult),
    Range(#[serde(with = "prost_serde")] RangeResponse),
    ReadIndex { term: u64, index: u64 },
    LeaseRenew { #[serde(with = "prost_serde")] header: ResponseHeader, ttl: i64 },
    LeaseTtl(#[serde(with = "prost_serde")] LeaseTimeToLiveResponse),
    LeaseLeases(#[serde(with = "prost_serde")] LeaseLeasesResponse),
    Admin(ClusterAdminResponse),
}

const FWD_TAG_BINCODE: u8 = 0;
const FWD_TAG_RAW_RANGE: u8 = 1;
const FWD_TAG_READ_INDEX: u8 = 2;
const FWD_TAG_PROPOSE: u8 = 3;

/// Zero-double-copy wire framing for `ForwardRequest`.
pub fn encode_forward_req(req: &ForwardRequest) -> std::result::Result<Vec<u8>, String> {
    use prost::Message;
    match req {
        ForwardRequest::ReadIndex => Ok(vec![FWD_TAG_READ_INDEX]),
        ForwardRequest::Range(r) => {
            let mut buf = Vec::with_capacity(1 + r.encoded_len());
            buf.push(FWD_TAG_RAW_RANGE);
            r.encode(&mut buf).map_err(|e| e.to_string())?;
            Ok(buf)
        }
        ForwardRequest::Propose(cmd) => encode_forward_propose_ref(cmd),
        other => {
            let mut buf = vec![FWD_TAG_BINCODE];
            bincode::serialize_into(&mut buf, other).map_err(|e| e.to_string())?;
            Ok(buf)
        }
    }
}

/// Zero-clone `Command` wire encoding for Follower -> Leader propose forwarding.
pub fn encode_forward_propose_ref(cmd: &Command) -> std::result::Result<Vec<u8>, String> {
    let mut buf = Vec::with_capacity(128);
    buf.push(FWD_TAG_PROPOSE);
    bincode::serialize_into(&mut buf, cmd).map_err(|e| e.to_string())?;
    Ok(buf)
}

pub fn encode_raw_range_req(r: &RangeRequest) -> std::result::Result<Vec<u8>, String> {
    use prost::Message;
    let mut buf = Vec::with_capacity(1 + r.encoded_len());
    buf.push(FWD_TAG_RAW_RANGE);
    r.encode(&mut buf).map_err(|e| e.to_string())?;
    Ok(buf)
}

pub fn encode_read_index_req() -> Vec<u8> { vec![FWD_TAG_READ_INDEX] }

pub fn decode_forward_req(data: &[u8]) -> std::result::Result<ForwardRequest, String> {
    use prost::Message;
    match data.split_first() {
        Some((&FWD_TAG_READ_INDEX, _)) => Ok(ForwardRequest::ReadIndex),
        Some((&FWD_TAG_RAW_RANGE, rest)) => RangeRequest::decode(rest).map(ForwardRequest::Range).map_err(|e| e.to_string()),
        Some((&FWD_TAG_PROPOSE, rest)) => bin_codec::decode::<Command>(rest).map(ForwardRequest::Propose).map_err(|e| e.to_string()),
        Some((&FWD_TAG_BINCODE, rest)) => bin_codec::decode(rest).map_err(|e| e.to_string()),
        _ => Err("empty or unknown forward request frame".into()),
    }
}

pub fn encode_forward_resp(resp: &crate::error::Result<ForwardResponse>) -> std::result::Result<Vec<u8>, String> {
    use prost::Message;
    match resp {
        Ok(ForwardResponse::ReadIndex { term, index }) => {
            let mut buf = [0u8; 17];
            buf[0] = FWD_TAG_READ_INDEX;
            buf[1..9].copy_from_slice(&term.to_le_bytes());
            buf[9..17].copy_from_slice(&index.to_le_bytes());
            Ok(buf.to_vec())
        }
        Ok(ForwardResponse::Range(r)) => {
            let mut buf = Vec::with_capacity(1 + r.encoded_len());
            buf.push(FWD_TAG_RAW_RANGE);
            r.encode(&mut buf).map_err(|e| e.to_string())?;
            Ok(buf)
        }
        other => {
            let mut buf = vec![FWD_TAG_BINCODE];
            bincode::serialize_into(&mut buf, other).map_err(|e| e.to_string())?;
            Ok(buf)
        }
    }
}

pub fn decode_forward_resp(data: &[u8]) -> std::result::Result<crate::error::Result<ForwardResponse>, String> {
    use prost::Message;
    match data.split_first() {
        Some((&FWD_TAG_READ_INDEX, rest)) if rest.len() == 16 => {
            let term = u64::from_le_bytes(rest[0..8].try_into().unwrap());
            let index = u64::from_le_bytes(rest[8..16].try_into().unwrap());
            Ok(Ok(ForwardResponse::ReadIndex { term, index }))
        }
        Some((&FWD_TAG_RAW_RANGE, rest)) => RangeResponse::decode(rest).map(|r| Ok(ForwardResponse::Range(r))).map_err(|e| e.to_string()),
        Some((&FWD_TAG_BINCODE, rest)) => bin_codec::decode(rest).map_err(|e| e.to_string()),
        _ => Err("empty or unknown forward response frame".into()),
    }
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Command,
        R = RaftResponse,
        NodeId = u64,
        Node = RetcdNode
);

pub type RetcdLogId = openraft::type_config::alias::LogIdOf<TypeConfig>;
pub type RetcdVote = openraft::type_config::alias::VoteOf<TypeConfig>;
pub type RetcdEntry = openraft::type_config::alias::EntryOf<TypeConfig>;
pub type RetcdStoredMembership = openraft::type_config::alias::StoredMembershipOf<TypeConfig>;
pub type RetcdSnapshotMeta = openraft::type_config::alias::SnapshotMetaOf<TypeConfig>;
pub type RetcdSnapshot = openraft::type_config::alias::SnapshotOf<TypeConfig, tokio::fs::File>;
