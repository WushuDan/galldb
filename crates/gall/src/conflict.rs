use crate::model::Nut;
use tracing::debug;

/// The outcome produced by a [`ConflictJudge`] when two versions of a
/// document collide (typically during sync).
pub enum ConflictOutcome<T> {
    KeepLocal,
    KeepRemote,
    Merged(T),
}

/// Decides which version of a document wins when a conflict is detected.
pub trait ConflictJudge<T>: Send + Sync {
    fn resolve(&self, local: &Nut<T>, remote: &Nut<T>) -> ConflictOutcome<T>;
}

/// Last-write-wins: whichever `Nut` has the later timestamp is kept.
pub struct TimestampJudge;

impl<T: Clone> ConflictJudge<T> for TimestampJudge {
    fn resolve(&self, local: &Nut<T>, remote: &Nut<T>) -> ConflictOutcome<T> {
        if local.timestamp >= remote.timestamp {
            debug!(
                local_v = local.version,
                remote_v = remote.version,
                "TimestampJudge: KeepLocal"
            );
            ConflictOutcome::KeepLocal
        } else {
            debug!(
                local_v = local.version,
                remote_v = remote.version,
                "TimestampJudge: KeepRemote"
            );
            ConflictOutcome::KeepRemote
        }
    }
}

/// Highest `version` number wins.
pub struct VersionJudge;

impl<T: Clone> ConflictJudge<T> for VersionJudge {
    fn resolve(&self, local: &Nut<T>, remote: &Nut<T>) -> ConflictOutcome<T> {
        if local.version >= remote.version {
            debug!(
                local_v = local.version,
                remote_v = remote.version,
                "VersionJudge: KeepLocal"
            );
            ConflictOutcome::KeepLocal
        } else {
            debug!(
                local_v = local.version,
                remote_v = remote.version,
                "VersionJudge: KeepRemote"
            );
            ConflictOutcome::KeepRemote
        }
    }
}

/// Always keep the local document.
pub struct LocalWinsJudge;

impl<T> ConflictJudge<T> for LocalWinsJudge {
    fn resolve(&self, _local: &Nut<T>, _remote: &Nut<T>) -> ConflictOutcome<T> {
        debug!("LocalWinsJudge: KeepLocal");
        ConflictOutcome::KeepLocal
    }
}

/// Always keep the remote document.
pub struct RemoteWinsJudge;

impl<T> ConflictJudge<T> for RemoteWinsJudge {
    fn resolve(&self, _local: &Nut<T>, _remote: &Nut<T>) -> ConflictOutcome<T> {
        debug!("RemoteWinsJudge: KeepRemote");
        ConflictOutcome::KeepRemote
    }
}
