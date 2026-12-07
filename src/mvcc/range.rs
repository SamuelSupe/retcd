use std::collections::HashSet;
use std::ops::Bound;

use bytes::Bytes;

use crate::error::{Result, RetcdError};
use crate::proto::etcdserverpb::{
    RangeRequest, RequestOp, TxnRequest,
    range_request::{SortOrder, SortTarget},
    request_op,
};
use crate::proto::mvccpb;

const ZERO: &[u8] = &[0x00];
const MAX_TXN_DEPTH: usize = 16;

#[inline]
fn is_prefix_end(start: &[u8], end: &[u8]) -> bool {
    let Some(i) = start.iter().rposition(|&b| b < 0xff) else { return false };
    end.len() == i + 1 && end[..i] == start[..i] && end[i] == start[i] + 1
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyRange {
    Exact(Bytes),
    All,
    From(Bytes),
    Bounded { start: Bytes, end: Bytes },
}

impl KeyRange {
    pub fn from_etcd(key: Bytes, range_end: Bytes) -> Result<Self> {
        if key.is_empty() {
            return Err(RetcdError::EmptyKey);
        }
        Ok(Self::from_etcd_allow_empty_key(key, range_end))
    }

    pub fn from_etcd_allow_empty_key(key: Bytes, range_end: Bytes) -> Self {
        if range_end.is_empty() {
            Self::Exact(key)
        } else if range_end.as_ref() == ZERO {
            if key.as_ref() == ZERO || key.is_empty() { Self::All } else { Self::From(key) }
        } else {
            Self::Bounded { start: key, end: range_end }
        }
    }

    #[inline]
    pub fn is_exact(&self) -> Option<&Bytes> {
        match self { Self::Exact(k) => Some(k), _ => None }
    }

    #[inline]
    pub fn as_prefix(&self) -> Option<&[u8]> {
        match self {
            Self::All => Some(b""),
            Self::From(s) if !s.is_empty() && s.iter().all(|&b| b == 0xff) => Some(s.as_ref()),
            Self::Bounded { start, end } if is_prefix_end(start, end) => Some(start.as_ref()),
            _ => None,
        }
    }

    #[inline]
    pub fn contains(&self, k: &[u8]) -> bool {
        match self {
            Self::Exact(t) => k == t.as_ref(),
            Self::All => true,
            Self::From(s) => k >= s.as_ref(),
            Self::Bounded { start, end } => k >= start.as_ref() && k < end.as_ref(),
        }
    }

    #[inline]
    #[allow(clippy::type_complexity)]
    pub fn btree_bounds(&self) -> Option<(Bound<&[u8]>, Bound<&[u8]>)> {
        match self {
            Self::Exact(_) => None,
            Self::All => Some((Bound::Unbounded, Bound::Unbounded)),
            Self::From(s) => Some((Bound::Included(s.as_ref()), Bound::Unbounded)),
            Self::Bounded { start, end } if end > start => {
                Some((Bound::Included(start.as_ref()), Bound::Excluded(end.as_ref())))
            }
            Self::Bounded { .. } => None,
        }
    }
}

#[inline]
pub fn has_rev_filters(req: &RangeRequest) -> bool {
    req.min_mod_revision > 0 || req.max_mod_revision > 0 || req.min_create_revision > 0 || req.max_create_revision > 0
}

#[inline]
pub fn matches_rev_filters(kv: &mvccpb::KeyValue, req: &RangeRequest) -> bool {
    (req.min_mod_revision <= 0 || kv.mod_revision >= req.min_mod_revision)
        && (req.max_mod_revision <= 0 || kv.mod_revision <= req.max_mod_revision)
        && (req.min_create_revision <= 0 || kv.create_revision >= req.min_create_revision)
        && (req.max_create_revision <= 0 || kv.create_revision <= req.max_create_revision)
}

pub fn apply_range_options(kvs: &mut Vec<mvccpb::KeyValue>, req: &RangeRequest) -> (i64, bool) {
    if has_rev_filters(req) {
        kvs.retain(|kv| matches_rev_filters(kv, req));
    }
    let total = kvs.len() as i64;
    if req.count_only {
        kvs.clear();
        return (total, false);
    }
    let order = SortOrder::try_from(req.sort_order).unwrap_or(SortOrder::None);
    let target = SortTarget::try_from(req.sort_target).unwrap_or(SortTarget::Key);
    match order {
        SortOrder::None => {}
        SortOrder::Ascend if target != SortTarget::Key => kvs.sort_by(|a, b| cmp_kv(a, b, target)),
        SortOrder::Ascend => {}
        SortOrder::Descend if target == SortTarget::Key => kvs.reverse(),
        SortOrder::Descend => kvs.sort_by(|a, b| cmp_kv(b, a, target)),
    }
    let more = req.limit > 0 && (kvs.len() as i64) > req.limit;
    if more {
        kvs.truncate(req.limit as usize);
    }
    if req.keys_only {
        for kv in kvs.iter_mut() {
            kv.value = Bytes::new();
        }
    }
    (total, more)
}

fn cmp_kv(a: &mvccpb::KeyValue, b: &mvccpb::KeyValue, t: SortTarget) -> std::cmp::Ordering {
    match t {
        SortTarget::Key => a.key.cmp(&b.key),
        SortTarget::Version => a.version.cmp(&b.version).then_with(|| a.key.cmp(&b.key)),
        SortTarget::Create => a.create_revision.cmp(&b.create_revision).then_with(|| a.key.cmp(&b.key)),
        SortTarget::Mod => a.mod_revision.cmp(&b.mod_revision).then_with(|| a.key.cmp(&b.key)),
        SortTarget::Value => a.value.cmp(&b.value).then_with(|| a.key.cmp(&b.key)),
    }
}

pub fn validate_txn(txn: &TxnRequest, max_txn_ops: usize) -> Result<()> {
    validate_txn_inner(txn, max_txn_ops, 0, &mut 0, &mut HashSet::new(), &mut Vec::new())
}

fn validate_txn_inner(
    txn: &TxnRequest,
    max_ops: usize,
    depth: usize,
    count: &mut usize,
    outer_puts: &mut HashSet<Bytes>,
    outer_dels: &mut Vec<KeyRange>,
) -> Result<()> {
    *count += txn.compare.len();
    if depth > MAX_TXN_DEPTH || *count > max_ops {
        return Err(RetcdError::TooManyOps);
    }
    if txn.compare.iter().any(|c| c.key.is_empty()) {
        return Err(RetcdError::EmptyKey);
    }
    let (mut sp, mut sd) = (outer_puts.clone(), outer_dels.clone());
    validate_branch(&txn.success, max_ops, depth, count, &mut sp, &mut sd)?;
    let (mut fp, mut fd) = (outer_puts.clone(), outer_dels.clone());
    validate_branch(&txn.failure, max_ops, depth, count, &mut fp, &mut fd)?;
    outer_puts.extend(sp);
    outer_puts.extend(fp);
    outer_dels.extend(sd);
    outer_dels.extend(fd);
    Ok(())
}

fn validate_branch(
    ops: &[RequestOp],
    max_ops: usize,
    depth: usize,
    count: &mut usize,
    puts: &mut HashSet<Bytes>,
    dels: &mut Vec<KeyRange>,
) -> Result<()> {
    *count += ops.len();
    if *count > max_ops {
        return Err(RetcdError::TooManyOps);
    }
    for op in ops {
        match &op.request {
            Some(request_op::Request::RequestRange(r)) if r.key.is_empty() => return Err(RetcdError::EmptyKey),
            Some(request_op::Request::RequestPut(p)) => {
                if p.key.is_empty() {
                    return Err(RetcdError::EmptyKey);
                }
                if !puts.insert(p.key.clone()) || dels.iter().any(|r| r.contains(&p.key)) {
                    return Err(RetcdError::DuplicateKeyInTxn);
                }
            }
            Some(request_op::Request::RequestDeleteRange(d)) => {
                let range = KeyRange::from_etcd(d.key.clone(), d.range_end.clone())?;
                if puts.iter().any(|k| range.contains(k)) {
                    return Err(RetcdError::DuplicateKeyInTxn);
                }
                dels.push(range);
            }
            Some(request_op::Request::RequestTxn(nested)) => {
                validate_txn_inner(nested, max_ops, depth + 1, count, puts, dels)?;
            }
            _ => {}
        }
    }
    Ok(())
}
