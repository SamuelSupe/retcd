use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use bytes::Bytes;
use foldhash::{HashMap, HashMapExt};
use rand::RngExt;

use crate::config::MAX_LEASE_TTL_SECS;
use crate::error::{Result, RetcdError};
use crate::storage::StoredLeaseRecord;

#[derive(Debug, Clone)]
pub struct LeaseItem {
    pub id: i64,
    pub granted_ttl_secs: i64,
    pub expiry: Instant,
    pub attached_keys: BTreeSet<Bytes>,
    pub dirty: bool,
}

impl LeaseItem {
    pub fn remaining_ttl_secs(&self, now: Instant) -> i64 {
        if now >= self.expiry {
            return 0;
        }
        let rem = self.expiry.saturating_duration_since(now);
        (rem.as_secs() as i64 + i64::from(rem.subsec_nanos() > 0)).min(self.granted_ttl_secs)
    }
}

#[derive(Debug)]
pub struct LeaseManager {
    leases: HashMap<i64, LeaseItem>,
    expiry_queue: BTreeSet<(Instant, i64)>,
}

impl Default for LeaseManager {
    fn default() -> Self {
        Self { leases: HashMap::new(), expiry_queue: BTreeSet::new() }
    }
}

impl LeaseManager {
    pub fn new() -> Self { Self::default() }
    pub fn len(&self) -> usize { self.leases.len() }
    pub fn is_empty(&self) -> bool { self.leases.is_empty() }
    pub fn granted_ttl(&self, id: i64) -> Option<i64> { self.leases.get(&id).map(|l| l.granted_ttl_secs) }

    pub fn generate_id<S: std::hash::BuildHasher>(&self, overlay_live: &std::collections::HashMap<i64, Option<i64>, S>) -> i64 {
        let mut rng = rand::rng();
        loop {
            let raw = (rng.random::<u64>() & 0x7fff_ffff_ffff_ffff) as i64;
            if raw > 0 && !self.leases.contains_key(&raw) && !matches!(overlay_live.get(&raw), Some(Some(_))) {
                return raw;
            }
        }
    }

    pub fn normalize_ttl(ttl: i64) -> Result<i64> {
        if ttl > MAX_LEASE_TTL_SECS { return Err(RetcdError::LeaseTtlTooLarge); }
        Ok(ttl.max(1))
    }

    pub fn insert_granted(&mut self, id: i64, granted_ttl_secs: i64, now: Instant) {
        self.insert_with_effective_ttl(id, granted_ttl_secs, granted_ttl_secs, now);
    }

    pub fn insert_with_effective_ttl(&mut self, id: i64, granted_ttl_secs: i64, eff_secs: i64, now: Instant) {
        if let Some(old) = self.leases.remove(&id) {
            self.expiry_queue.remove(&(old.expiry, id));
        }
        let expiry = now + Duration::from_secs(eff_secs.max(1) as u64);
        self.leases.insert(id, LeaseItem { id, granted_ttl_secs, expiry, attached_keys: BTreeSet::new(), dirty: false });
        self.expiry_queue.insert((expiry, id));
    }

    pub fn restore_from_records(records: Vec<StoredLeaseRecord>, min_grace_secs: i64) -> Self {
        let (mut mgr, now) = (Self::new(), Instant::now());
        for rec in records {
            let granted = rec.granted_ttl_secs.max(1);
            let rem = if rec.remaining_ttl_secs > 0 { rec.remaining_ttl_secs } else { granted };
            mgr.insert_with_effective_ttl(rec.id, granted, rem.max(min_grace_secs.max(1)).min(granted), now);
        }
        mgr
    }

    pub fn remove(&mut self, id: i64) -> Option<LeaseItem> {
        let item = self.leases.remove(&id)?;
        self.expiry_queue.remove(&(item.expiry, id));
        Some(item)
    }

    pub fn renew(&mut self, id: i64, now: Instant) -> Result<i64> {
        let item = self.leases.get_mut(&id).ok_or(RetcdError::LeaseNotFound)?;
        let new_exp = now + Duration::from_secs(item.granted_ttl_secs as u64);
        self.expiry_queue.remove(&(item.expiry, id));
        item.expiry = new_exp;
        item.dirty = true;
        self.expiry_queue.insert((new_exp, id));
        Ok(item.granted_ttl_secs)
    }

    pub fn clear_dirty(&mut self, updates: &[(i64, i64)]) {
        for &(id, _) in updates {
            if let Some(item) = self.leases.get_mut(&id) { item.dirty = false; }
        }
    }

    pub fn time_to_live(&self, id: i64, keys: bool, now: Instant) -> Option<(i64, i64, Vec<Bytes>)> {
        let item = self.leases.get(&id)?;
        let attached = if keys { item.attached_keys.iter().cloned().collect() } else { Vec::new() };
        Some((item.remaining_ttl_secs(now), item.granted_ttl_secs, attached))
    }

    pub fn list_ids(&self) -> Vec<i64> {
        let mut ids: Vec<i64> = self.leases.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    pub fn attached_keys(&self, id: i64) -> Vec<Bytes> {
        self.leases.get(&id).map(|l| l.attached_keys.iter().cloned().collect()).unwrap_or_default()
    }

    pub fn attach_key(&mut self, id: i64, key: Bytes) {
        if let Some(item) = self.leases.get_mut(&id) { item.attached_keys.insert(key); }
    }

    pub fn detach_key(&mut self, id: i64, key: &[u8]) {
        if let Some(item) = self.leases.get_mut(&id) { item.attached_keys.remove(key); }
    }

    pub fn collect_expired(&self, now: Instant, max_limit: usize) -> Vec<i64> {
        self.expiry_queue.iter().take_while(|&&(e, _)| e <= now).take(max_limit).map(|&(_, id)| id).collect()
    }

    /// Periodic checkpoint exports ONLY leases renewed (`dirty`) since last checkpoint, bounded by `max_limit`.
    pub fn collect_dirty_checkpoints(&self, now: Instant, max_limit: usize) -> Vec<(i64, i64)> {
        self.leases
            .values()
            .filter(|l| l.dirty)
            .take(max_limit)
            .map(|l| (l.id, l.remaining_ttl_secs(now).max(1)))
            .collect()
    }

    pub fn collect_all_checkpoints(&self, now: Instant) -> Vec<(i64, i64)> {
        self.leases.values().map(|l| (l.id, l.remaining_ttl_secs(now).max(1))).collect()
    }
}
