//! Terminal-proof store (T7 hand-off): per-task persistent confirmation with
//! full field matching against the committed archive plus idempotent cold
//! transfer. Uncommitted archives never yield a proof; a projection that
//! does not fit the frame budget can never confirm a public Completed.
use super::*;
use super::finalization::*;
use bcs_dist_model::*;
use bcs_service_api::port::repo::distributed::common::{IdempotentWrite, StoreError};

impl GroupArtifactStore {
    pub(super) async fn store_confirm_terminal_proof(
        &self,
        scope: &TaskScope,
        group: &GroupId,
        tid: &Tid,
        proof: &TerminalProof,
    ) -> Result<IdempotentWrite, StoreError> {
        let hash = archive_key(scope, group, tid)?;
        let Some(row) = self.read_row(&hash).await? else {
            return Err(not_applied("archive_absent"));
        };
        row.verify_identity(scope, group, tid)?;
        match row.state.as_str() {
            PREPARING => return Err(not_applied("archive_not_committed")),
            EXPIRED => return Err(not_applied("archive_expired")),
            _ => {}
        }
        let archive = stored_request(&row)?;
        let Some(commit_id) = &row.commit_id else {
            return Err(invalid("archive_corrupt"));
        };
        if proof.key.scope != archive.round.scope
            || proof.key.group != archive.round.group
            || proof.key.sid != archive.round.sid
            || proof.key.tid != archive.round.tid
            || proof.key.generation != archive.round.generation
            || proof.commit_id.0 != *commit_id
            || proof.commit_seq != archive.record.source_commit
            || proof.status != archive.record.status
            || proof.result_ref.key != row.result_key
            || proof.result_ref.digest.0 != row.result_digest
            || proof.schema_version != RoundSchemaVersion::V1
        {
            return Err(invalid("terminal_proof_mismatch"));
        }
        // Never a public Completed when the saved projection does not fit:
        // B+1 only leads to a bounded failure finale.
        if proof.status == TerminalStatus::Completed && row.projection_fits != Some(1) {
            return Err(invalid("archive_projection_overflow"));
        }
        if let Some(existing) = &row.proof_json {
            let confirmed: TerminalProof =
                serde_json::from_str(existing).map_err(|_| invalid("archive_corrupt"))?;
            return Ok(if &confirmed == proof {
                IdempotentWrite::AlreadyApplied
            } else {
                return Err(invalid("terminal_proof_conflict"));
            });
        }
        let proof_json = serde_json::to_string(proof).map_err(|_| invalid("archive_encoding"))?;
        let outcome = self
            .db
            .execute(DbStatement::with_params(
                "UPDATE bcs_fsm_task_archives SET proof_json = ?, updated_at = ? \
                 WHERE archive_hash = ? AND state = 'committed' AND proof_json IS NULL",
                vec![
                    DbValue::String(proof_json.clone()),
                    numeric(now_millis()),
                    DbValue::String(hash.clone()),
                ],
            ))
            .await;
        if outcome
            .as_ref()
            .is_ok_and(|result| result.affected_rows == 1)
        {
            return Ok(IdempotentWrite::Applied);
        }
        match self.read_row(&hash).await? {
            Some(row) => match &row.proof_json {
                Some(existing) if existing == &proof_json => {
                    Ok(IdempotentWrite::AlreadyApplied)
                }
                Some(_) => Err(invalid("terminal_proof_conflict")),
                None => Err(StoreError::OutcomeUnknown {
                    operation_id: hash,
                }),
            },
            None => Err(not_applied("archive_absent")),
        }
    }

    pub(super) async fn store_get_terminal_proof(
        &self,
        grants: &ArchiveGrants,
        scope: &TaskScope,
        group: &GroupId,
        tid: &Tid,
    ) -> Result<Option<TerminalProof>, StoreError> {
        if !grants.read {
            return Err(not_applied("archive_not_disclosed"));
        }
        let hash = archive_key(scope, group, tid)?;
        let Some(row) = self.read_row(&hash).await? else {
            return Ok(None);
        };
        row.verify_identity(scope, group, tid)?;
        if row.state != COMMITTED {
            return Ok(None);
        }
        let Some(existing) = &row.proof_json else {
            return Ok(None);
        };
        let proof: TerminalProof =
            serde_json::from_str(existing).map_err(|_| invalid("archive_corrupt"))?;
        Ok(Some(proof))
    }
}
