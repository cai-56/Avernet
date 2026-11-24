//! Request intent is not authority. Abandonment first advances the exact
//! checkpoint head so a delayed acceptance cannot land, then releases the intent.
use super::*;

pub struct Reserved {
    pub(super) request: GroupStartRequest,
    snapshot: AcquiredSession,
    intent_version: Version,
    intent: Value,
}
impl Prototype {
    pub async fn reserve_only(&self, request: &GroupStartRequest) -> Result<Reserved, StoreError> {
        self.validate(&request.input.key)?;
        self.prepare(request).await?;
        let snapshot=self.acquired(&request.input.key.sid).await?;
        let state=&snapshot.envelope.checkpoint.runner_state.value;
        if records(state)?.iter().any(|r|r["terminal"].is_null()) { return Err(dependency("busy")); }
        if state["generation"].as_u64().and_then(|v|v.checked_add(1))!=Some(request.input.key.generation.get()) {
            return Err(error("stale_generation"));
        }
        if records(state)?.len()>=16 { return Err(dependency("round_capacity")); }
        let path=format!("request:{}",request.request_id.0);
        for _ in 0..8 {
            let old=self.document(&path).await?;
            if let Some((version,intent))=&old {
                if intent["state"]=="prepared" {
                    // A prepared request is not a conflicting accepted Task. An
                    // owner may retry its exact expected head; other intents wait.
                    if intent["request"]!=encode(request)? { return Err(dependency("request_pending")); }
                    if intent["head"]!=json!(snapshot.envelope.checkpoint.commit_seq.0)
                        || intent["owner"]!=encode(&snapshot.ownership.owner)? {
                        // acquired() has sealed this owner and loaded the exact
                        // current head. A prior owner/head can no longer commit.
                        // Retarget only the same original request and generation;
                        // stale generation was rejected before this loop.
                        let mut recovered=intent.clone();
                        recovered["head"]=json!(snapshot.envelope.checkpoint.commit_seq.0);
                        recovered["owner"]=encode(&snapshot.ownership.owner)?;
                        if !self.replace(&path,Some(version.clone()),recovered).await? {
                            continue;
                        }
                        continue;
                    }
                    return Ok(Reserved { request:request.clone(),snapshot,intent_version:version.clone(),intent:intent.clone() });
                }
                if intent["state"]!="abandoned" { return Err(error("request_state")); }
            }
            let intent=json!({"state":"prepared","request":request,
                "head":snapshot.envelope.checkpoint.commit_seq.0,"owner":snapshot.ownership.owner});
            if self.replace(&path,old.map(|(v,_)|v),intent.clone()).await? {
                let (intent_version,stored)=self.document(&path).await?.ok_or_else(||dependency("request_missing"))?;
                if stored!=intent { return Err(dependency("request_raced")); }
                return Ok(Reserved { request:request.clone(),snapshot,intent_version,intent });
            }
        }
        Err(dependency("request_contention"))
    }
    async fn release_intent(&self,reserved:&Reserved)->Result<(),StoreError> {
        let path=format!("request:{}",reserved.request.request_id.0);
        let old=self.document(&path).await?.ok_or_else(||dependency("request_missing"))?;
        if old.1["state"]=="abandoned" { return Ok(()); }
        if old.0!=reserved.intent_version || old.1!=reserved.intent { return Err(dependency("request_replaced")); }
        let mut abandoned=old.1; abandoned["state"]=json!("abandoned");
        if self.replace(&path,Some(old.0),abandoned).await? { Ok(()) } else { Err(dependency("request_raced")) }
    }
    pub async fn abandon(&self,reserved:&Reserved)->Result<(),StoreError> {
        let current=self.acquired(&reserved.request.input.key.sid).await?;
        if self.find_request(&reserved.request).await?.is_some() { return Err(error("already_accepted")); }
        // A seal fences old owners; a same-owner no-op business commit fences a
        // late acceptance with the reserved expected sequence. No expiry guess.
        if current.ownership.owner==reserved.snapshot.ownership.owner
            && current.envelope.checkpoint.commit_seq==reserved.snapshot.envelope.checkpoint.commit_seq {
            let state=current.envelope.checkpoint.runner_state.value.clone();
            self.commit(current,state,"abandon-fence").await?;
        }
        self.release_intent(reserved).await
    }
    pub async fn commit_reserved(&self,reserved:&Reserved)->Result<Admission,StoreError> {
        let request=&reserved.request;
        if let Some(original)=self.find_request(request).await? {
            return Ok(self.replay(request,original));
        }
        let path=format!("request:{}",request.request_id.0);
        let current=self.document(&path).await?.ok_or_else(||dependency("request_missing"))?;
        if current.0!=reserved.intent_version || current.1!=reserved.intent { return Err(error("abandoned_attempt")); }
        let mut state=reserved.snapshot.envelope.checkpoint.runner_state.value.clone();
        state["generation"]=json!(request.input.key.generation.get());
        records_mut(&mut state)?.push(json!({"accepted":request,"terminal":null,
            "dispatch_intent":false,"dispatched":false,"append":false,"published":false}));
        let snapshot=AcquiredSession { ownership:reserved.snapshot.ownership.clone(),
            envelope:reserved.snapshot.envelope.clone(),last_commit:reserved.snapshot.last_commit.clone() };
        match self.commit(snapshot,state,&request.request_id.0).await {
            Ok(())=>Ok(Admission::New{accepted:request.clone()}),
            Err(StoreError::NotApplied{code}) if code=="commit_conflict"=>{
                if let Some(original)=self.find_request(request).await? { return Ok(self.replay(request,original)); }
                let now=self.acquired(&request.input.key.sid).await?;
                if now.envelope.checkpoint.commit_seq==reserved.snapshot.envelope.checkpoint.commit_seq
                    && now.ownership.owner==reserved.snapshot.ownership.owner {
                    return Err(dependency("unresolved_conflict"));
                }
                self.release_intent(reserved).await?;
                if records(&now.envelope.checkpoint.runner_state.value)?.iter().any(|r|r["terminal"].is_null()) {
                    Ok(Admission::Busy)
                } else { Err(error("stale_generation")) }
            }
            Err(e)=>Err(e), // unknown acceptance must never release its reservation
        }
    }
    pub(super) fn replay(&self,request:&GroupStartRequest,original:AcceptedRound)->Admission {
        if original.request_digest==request.request_digest && original.input.key.sid==request.input.key.sid {
            Admission::Replay{accepted:original}
        } else { Admission::Conflict }
    }
}
