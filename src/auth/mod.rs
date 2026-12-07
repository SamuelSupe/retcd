use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use parking_lot::RwLock;
use rand::RngExt;
use ring::{hmac, pbkdf2};
use serde::{Deserialize, Serialize};

use crate::error::{Result, RetcdError};
use crate::mvcc::range::KeyRange;
use crate::proto::authpb::{Permission, permission::Type as PermType};

const PBKDF2_ITERS: u32 = 10_000;
const HASH_LEN: usize = 32;
const ROOT_USER: &str = "root";
const ROOT_ROLE: &str = "root";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredPerm {
    pub perm_type: i32,
    pub key: Vec<u8>,
    pub range_end: Vec<u8>,
}

impl StoredPerm {
    pub fn to_proto(&self) -> Permission {
        Permission {
            perm_type: self.perm_type,
            key: Bytes::from(self.key.clone()),
            range_end: Bytes::from(self.range_end.clone()),
        }
    }

    fn allows_mode(&self, need_write: bool) -> bool {
        match PermType::try_from(self.perm_type).unwrap_or(PermType::Read) {
            PermType::Readwrite => true,
            PermType::Write => need_write,
            PermType::Read => !need_write,
        }
    }

    /// Checks whether the granted permission range fully covers `[req_key, req_end)`.
    fn covers_range(&self, req_key: &[u8], req_end: &[u8]) -> bool {
        let perm_range = KeyRange::from_etcd_allow_empty_key(
            Bytes::copy_from_slice(&self.key),
            Bytes::copy_from_slice(&self.range_end),
        );
        if req_end.is_empty() {
            return perm_range.contains(req_key);
        }
        let req_range = KeyRange::from_etcd_allow_empty_key(
            Bytes::copy_from_slice(req_key),
            Bytes::copy_from_slice(req_end),
        );
        match (&perm_range, &req_range) {
            (KeyRange::All, _) => true,
            (KeyRange::From(ps), KeyRange::From(rs)) => rs.as_ref() >= ps.as_ref(),
            (KeyRange::From(ps), KeyRange::Bounded { start: rs, .. }) => rs.as_ref() >= ps.as_ref(),
            (KeyRange::Bounded { start: ps, end: pe }, KeyRange::Bounded { start: rs, end: re }) => {
                rs.as_ref() >= ps.as_ref() && re.as_ref() <= pe.as_ref()
            }
            (KeyRange::Exact(pk), KeyRange::Exact(rk)) => pk == rk,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StoredUser {
    pub password_hash: Option<([u8; 16], [u8; HASH_LEN])>,
    pub roles: BTreeSet<String>,
    pub version: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StoredRole {
    pub perms: Vec<StoredPerm>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuthState {
    pub enabled: bool,
    pub revision: u64,
    pub token_secret: [u8; 32],
    pub users: BTreeMap<String, StoredUser>,
    pub roles: BTreeMap<String, StoredRole>,
}

/// Deterministic, Raft-replicated RBAC mutations (PBKDF2 hashes & secrets are computed before proposing).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AuthOp {
    Enable { token_secret: [u8; 32] },
    Disable,
    UserAdd { name: String, password_hash: Option<([u8; 16], [u8; HASH_LEN])> },
    UserDelete { name: String },
    UserChangePassword { name: String, password_hash: ([u8; 16], [u8; HASH_LEN]) },
    UserGrantRole { user: String, role: String },
    UserRevokeRole { name: String, role: String },
    RoleAdd { name: String },
    RoleDelete { role: String },
    RoleGrantPermission { name: String, perm: StoredPerm },
    RoleRevokePermission { role: String, key: Vec<u8>, range_end: Vec<u8> },
}

pub fn hash_password(password: &str) -> ([u8; 16], [u8; HASH_LEN]) {
    let mut rng = rand::rng();
    let mut salt = [0u8; 16];
    rng.fill(&mut salt);
    let mut out = [0u8; HASH_LEN];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(PBKDF2_ITERS).unwrap(),
        &salt,
        password.as_bytes(),
        &mut out,
    );
    (salt, out)
}

pub fn verify_password(password: &str, salt: &[u8; 16], expected: &[u8; HASH_LEN]) -> bool {
    pbkdf2::verify(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(PBKDF2_ITERS).unwrap(),
        salt,
        password.as_bytes(),
        expected,
    )
    .is_ok()
}

pub fn random_secret() -> [u8; 32] {
    let mut rng = rand::rng();
    let mut s = [0u8; 32];
    rng.fill(&mut s);
    s
}

fn unix_now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn from_hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) { return None; }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

pub struct AuthManager {
    enabled: AtomicBool,
    token_ttl_secs: u64,
    state: RwLock<AuthState>,
}

impl AuthManager {
    pub fn new(initial: AuthState, token_ttl_secs: u64) -> Self {
        let enabled = AtomicBool::new(initial.enabled);
        Self {
            enabled,
            token_ttl_secs: token_ttl_secs.max(10),
            state: RwLock::new(initial),
        }
    }

    /// Zero-overhead ~0.5ns check for hot KV/Watch/Lease paths when Auth is disabled.
    #[inline]
    pub fn is_enabled(&self) -> bool { self.enabled.load(Ordering::Acquire) }

    pub fn status(&self) -> (bool, u64) {
        let s = self.state.read();
        (s.enabled, s.revision)
    }

    pub fn replace_state(&self, new_state: AuthState) {
        let en = new_state.enabled;
        *self.state.write() = new_state;
        self.enabled.store(en, Ordering::Release);
    }

    pub fn snapshot_state(&self) -> AuthState {
        self.state.read().clone()
    }

    /// Applies an `AuthOp` to a cloned candidate `AuthState` (used during state machine staging before disk commit).
    pub fn stage_op(state: &mut AuthState, op: &AuthOp) -> Result<()> {
        match op {
            AuthOp::Enable { token_secret } => {
                let root = state.users.get(ROOT_USER).ok_or(RetcdError::RootUserNotExist)?;
                if !root.roles.contains(ROOT_ROLE) {
                    return Err(RetcdError::RootRoleNotExist);
                }
                if state.token_secret == [0u8; 32] {
                    state.token_secret = *token_secret;
                }
                state.enabled = true;
                state.revision += 1;
            }
            AuthOp::Disable => {
                if state.enabled {
                    state.enabled = false;
                    state.revision += 1;
                }
            }
            AuthOp::UserAdd { name, password_hash } => {
                if name.is_empty() { return Err(RetcdError::UserEmpty); }
                if state.users.contains_key(name) { return Err(RetcdError::UserAlreadyExists); }
                state.users.insert(name.clone(), StoredUser {
                    password_hash: *password_hash,
                    roles: BTreeSet::new(),
                    version: 1,
                });
                state.revision += 1;
            }
            AuthOp::UserDelete { name } => {
                if name == ROOT_USER && state.enabled {
                    return Err(RetcdError::InvalidArgument("cannot delete root user while auth is enabled".into()));
                }
                if state.users.remove(name).is_none() { return Err(RetcdError::UserNotFound); }
                state.revision += 1;
            }
            AuthOp::UserChangePassword { name, password_hash } => {
                let u = state.users.get_mut(name).ok_or(RetcdError::UserNotFound)?;
                u.password_hash = Some(*password_hash);
                u.version += 1;
                state.revision += 1;
            }
            AuthOp::UserGrantRole { user, role } => {
                if !state.roles.contains_key(role) { return Err(RetcdError::RoleNotFound); }
                let u = state.users.get_mut(user).ok_or(RetcdError::UserNotFound)?;
                u.roles.insert(role.clone());
                state.revision += 1;
            }
            AuthOp::UserRevokeRole { name, role } => {
                if name == ROOT_USER && role == ROOT_ROLE && state.enabled {
                    return Err(RetcdError::InvalidArgument("cannot revoke root role from root user while auth is enabled".into()));
                }
                let u = state.users.get_mut(name).ok_or(RetcdError::UserNotFound)?;
                if !u.roles.remove(role) { return Err(RetcdError::RoleNotFound); }
                state.revision += 1;
            }
            AuthOp::RoleAdd { name } => {
                if name.is_empty() { return Err(RetcdError::RoleEmpty); }
                if state.roles.contains_key(name) { return Err(RetcdError::RoleAlreadyExists); }
                state.roles.insert(name.clone(), StoredRole::default());
                state.revision += 1;
            }
            AuthOp::RoleDelete { role } => {
                if role == ROOT_ROLE && state.enabled {
                    return Err(RetcdError::InvalidArgument("cannot delete root role while auth is enabled".into()));
                }
                if state.roles.remove(role).is_none() { return Err(RetcdError::RoleNotFound); }
                for u in state.users.values_mut() { u.roles.remove(role); }
                state.revision += 1;
            }
            AuthOp::RoleGrantPermission { name, perm } => {
                let r = state.roles.get_mut(name).ok_or(RetcdError::RoleNotFound)?;
                if let Some(existing) = r.perms.iter_mut().find(|p| p.key == perm.key && p.range_end == perm.range_end) {
                    existing.perm_type = perm.perm_type;
                } else {
                    r.perms.push(perm.clone());
                }
                state.revision += 1;
            }
            AuthOp::RoleRevokePermission { role, key, range_end } => {
                let r = state.roles.get_mut(role).ok_or(RetcdError::RoleNotFound)?;
                let before = r.perms.len();
                r.perms.retain(|p| !(p.key == *key && p.range_end == *range_end));
                if r.perms.len() == before {
                    return Err(RetcdError::InvalidArgument("permission is not granted to the role".into()));
                }
                state.revision += 1;
            }
        }
        Ok(())
    }

    pub fn authenticate(&self, name: &str, password: &str) -> Result<String> {
        let s = self.state.read();
        if !s.enabled { return Err(RetcdError::AuthNotEnabled); }
        let user = s.users.get(name).ok_or(RetcdError::AuthFailed)?;
        let Some((salt, hash)) = &user.password_hash else { return Err(RetcdError::AuthFailed); };
        if !verify_password(password, salt, hash) {
            return Err(RetcdError::AuthFailed);
        }
        let exp = unix_now_secs().saturating_add(self.token_ttl_secs);
        let payload = format!("{}.{}.{}", to_hex(name.as_bytes()), exp, user.version);
        let key = hmac::Key::new(hmac::HMAC_SHA256, &s.token_secret);
        let sig = hmac::sign(&key, payload.as_bytes());
        Ok(format!("{payload}.{}", to_hex(sig.as_ref())))
    }

    fn verify_token_user(&self, token: Option<&str>) -> Result<String> {
        let token = token.filter(|t| !t.is_empty()).ok_or(RetcdError::InvalidAuthToken)?;
        let mut parts = token.split('.');
        let (user_hex, exp_s, ver_s, sig_hex) = match (parts.next(), parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some(u), Some(e), Some(v), Some(sig), None) => (u, e, v, sig),
            _ => return Err(RetcdError::InvalidAuthToken),
        };
        let exp: u64 = exp_s.parse().map_err(|_| RetcdError::InvalidAuthToken)?;
        let ver: u64 = ver_s.parse().map_err(|_| RetcdError::InvalidAuthToken)?;
        if unix_now_secs() > exp { return Err(RetcdError::InvalidAuthToken); }
        let sig = from_hex(sig_hex).ok_or(RetcdError::InvalidAuthToken)?;
        let user_bytes = from_hex(user_hex).ok_or(RetcdError::InvalidAuthToken)?;
        let user_name = String::from_utf8(user_bytes).map_err(|_| RetcdError::InvalidAuthToken)?;

        let s = self.state.read();
        let payload = format!("{user_hex}.{exp_s}.{ver_s}");
        let key = hmac::Key::new(hmac::HMAC_SHA256, &s.token_secret);
        hmac::verify(&key, payload.as_bytes(), &sig).map_err(|_| RetcdError::InvalidAuthToken)?;
        let user = s.users.get(&user_name).ok_or(RetcdError::InvalidAuthToken)?;
        if user.version != ver { return Err(RetcdError::InvalidAuthToken); }
        Ok(user_name)
    }

    pub fn check_root(&self, token: Option<&str>) -> Result<()> {
        if !self.is_enabled() { return Ok(()); }
        let user = self.verify_token_user(token)?;
        let s = self.state.read();
        if s.users.get(&user).is_some_and(|u| u.roles.contains(ROOT_ROLE)) {
            Ok(())
        } else {
            Err(RetcdError::PermissionDenied)
        }
    }

    pub fn check_authenticated(&self, token: Option<&str>) -> Result<String> {
        if !self.is_enabled() { return Ok(String::new()); }
        self.verify_token_user(token)
    }

    pub fn check_range_perm(&self, token: Option<&str>, key: &[u8], range_end: &[u8], need_write: bool) -> Result<()> {
        if !self.is_enabled() { return Ok(()); }
        let user_name = self.verify_token_user(token)?;
        let s = self.state.read();
        let Some(user) = s.users.get(&user_name) else { return Err(RetcdError::InvalidAuthToken); };
        if user.roles.contains(ROOT_ROLE) { return Ok(()); }
        for rname in &user.roles {
            if let Some(role) = s.roles.get(rname)
                && role.perms.iter().any(|p| p.allows_mode(need_write) && p.covers_range(key, range_end))
            {
                return Ok(());
            }
        }
        Err(RetcdError::PermissionDenied)
    }

    pub fn user_get(&self, name: &str) -> Result<Vec<String>> {
        let s = self.state.read();
        let u = s.users.get(name).ok_or(RetcdError::UserNotFound)?;
        Ok(u.roles.iter().cloned().collect())
    }

    pub fn user_list(&self) -> Vec<String> {
        self.state.read().users.keys().cloned().collect()
    }

    pub fn role_get(&self, role: &str) -> Result<Vec<Permission>> {
        let s = self.state.read();
        let r = s.roles.get(role).ok_or(RetcdError::RoleNotFound)?;
        Ok(r.perms.iter().map(StoredPerm::to_proto).collect())
    }

    pub fn role_list(&self) -> Vec<String> {
        self.state.read().roles.keys().cloned().collect()
    }
}
