use serde::{Deserialize, Serialize};
use thiserror::Error;
use tonic::Status;

#[derive(Debug, Clone, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum RetcdError {
    #[error("etcdserver: key is not provided")]
    EmptyKey,
    #[error("etcdserver: key not found")]
    KeyNotFound,
    #[error("etcdserver: duplicate key given in txn request")]
    DuplicateKeyInTxn,
    #[error("etcdserver: too many operations in txn request")]
    TooManyOps,
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision,
    #[error("etcdserver: mvcc: required revision has been compacted")]
    Compacted(i64),
    #[error("etcdserver: requested lease not found")]
    LeaseNotFound,
    #[error("etcdserver: lease already exists")]
    LeaseAlreadyExists,
    #[error("etcdserver: too large lease TTL")]
    LeaseTtlTooLarge,
    #[error("etcdserver: request is too large")]
    RequestTooLarge,
    #[error("etcdserver: mvcc: database space exceeded")]
    NoSpace,
    #[error("etcdserver: authentication is not enabled")]
    AuthNotEnabled,
    #[error("etcdserver: authentication failed, invalid user ID or password")]
    AuthFailed,
    #[error("etcdserver: invalid auth token")]
    InvalidAuthToken,
    #[error("etcdserver: permission denied")]
    PermissionDenied,
    #[error("etcdserver: user name not found")]
    UserNotFound,
    #[error("etcdserver: user name already exists")]
    UserAlreadyExists,
    #[error("etcdserver: user name is empty")]
    UserEmpty,
    #[error("etcdserver: role name not found")]
    RoleNotFound,
    #[error("etcdserver: role name already exists")]
    RoleAlreadyExists,
    #[error("etcdserver: role name is empty")]
    RoleEmpty,
    #[error("etcdserver: root user does not exist")]
    RootUserNotExist,
    #[error("etcdserver: root user does not have root role")]
    RootRoleNotExist,
    #[error("etcdserver: server stopped")]
    Stopped,
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("internal error: {0}")]
    Internal(String),
}

pub type Result<T> = std::result::Result<T, RetcdError>;

macro_rules! impl_storage_from {
    ($($ty:ty),* $(,)?) => {
        $(impl From<$ty> for RetcdError {
            fn from(e: $ty) -> Self { Self::Storage(e.to_string()) }
        })*
    };
}

impl_storage_from!(
    redb::Error, redb::DatabaseError, redb::TransactionError, redb::TableError,
    redb::CommitError, redb::StorageError, redb::CompactionError, redb::SetDurabilityError, std::io::Error,
);

impl From<RetcdError> for Status {
    fn from(err: RetcdError) -> Self {
        match err {
            RetcdError::EmptyKey | RetcdError::KeyNotFound | RetcdError::DuplicateKeyInTxn
            | RetcdError::TooManyOps | RetcdError::RequestTooLarge | RetcdError::AuthFailed
            | RetcdError::UserEmpty | RetcdError::RoleEmpty => Status::invalid_argument(err.to_string()),
            RetcdError::FutureRevision | RetcdError::Compacted(_) | RetcdError::LeaseTtlTooLarge => Status::out_of_range(err.to_string()),
            RetcdError::LeaseNotFound => Status::not_found(err.to_string()),
            RetcdError::NoSpace => Status::resource_exhausted(err.to_string()),
            RetcdError::InvalidAuthToken => Status::unauthenticated(err.to_string()),
            RetcdError::PermissionDenied => Status::permission_denied(err.to_string()),
            RetcdError::LeaseAlreadyExists | RetcdError::AuthNotEnabled
            | RetcdError::UserNotFound | RetcdError::UserAlreadyExists
            | RetcdError::RoleNotFound | RetcdError::RoleAlreadyExists
            | RetcdError::RootUserNotExist | RetcdError::RootRoleNotExist => Status::failed_precondition(err.to_string()),
            RetcdError::Stopped => Status::unavailable(err.to_string()),
            RetcdError::InvalidArgument(msg) => Status::invalid_argument(msg),
            RetcdError::Storage(msg) => Status::internal(format!("storage error: {msg}")),
            RetcdError::Internal(msg) => Status::internal(msg),
        }
    }
}
