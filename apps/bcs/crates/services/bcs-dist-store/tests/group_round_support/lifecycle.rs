use super::*;
use sha2::{Digest as _, Sha256};

pub(super) fn digest(value: &Value) -> Result<Digest, StoreError> {
    let bytes = serde_json::to_vec(value).map_err(|_| error("encode"))?;
    Ok(Digest(format!("{:x}", Sha256::digest(bytes))))
}
impl Prototype {
    /// Simulated external receiver: durable idempotent accept keyed by full round.
    /// This proves a prototype effect executes; it is NOT a real A2A Connector.
    pub async fn dispatch(&self, key: &RoundKey) -> Result<(), StoreError> {
        self.validate(key)?;
        let a = self.acquired(&key.sid).await?;
        let mut state = a.envelope.checkpoint.runner_state.value.clone();
        let r = matching(&mut state, key)?;
        if !r["terminal"].is_null() { return Err(error("terminal_dispatch")); }
        r["dispatch_intent"] = json!(true);
        let sink = format!("sink:{}", key.tid.0);
        let content = json!({"key": key, "input": r["accepted"]["input"]});
        self.commit(a,state,"dispatch-intent").await?;
        let a=self.acquired(&key.sid).await?;
        let mut state=a.envelope.checkpoint.runner_state.value.clone();
        let r=matching(&mut state,key)?;
        match self.document(&sink).await? {
            Some((_, previous)) if previous != content => return Err(error("sink_conflict")),
            Some(_) => (),
            None => { if !self.replace(&sink, None, content).await? { return Err(dependency("sink_race")); } }
        }
        r["dispatched"] = json!(true);
        self.commit(a, state, "dispatch").await
    }
    pub async fn dispatch_without_ack(&self, key: &RoundKey) -> Result<(), StoreError> {
        self.validate(key)?;
        let a = self.acquired(&key.sid).await?;
        let mut state = a.envelope.checkpoint.runner_state.value.clone();
        let r = matching(&mut state, key)?;
        if !r["terminal"].is_null() { return Err(error("terminal_dispatch")); }
        r["dispatch_intent"] = json!(true);
        let sink = format!("sink:{}", key.tid.0);
        let content = json!({"key": key, "input": r["accepted"]["input"]});
        self.commit(a,state,"dispatch-intent").await?;
        if !self.replace(&sink,None,content).await? { return Err(dependency("sink_race")); }
        Ok(())
    }
    pub async fn corrupt_stop(&self,key:&RoundKey)->Result<(),StoreError> {
        self.replace(&format!("stopped:{}",key.tid.0),None,json!({"wrong":true})).await?; Ok(())
    }
    pub async fn restore_stop(&self,key:&RoundKey)->Result<(),StoreError> {
        let path=format!("stopped:{}",key.tid.0);
        let (v,_)=self.document(&path).await?.unwrap();
        self.replace(&path,Some(v),encode(key)?).await?; Ok(())
    }
    pub async fn corrupt_result(&self,key:&RoundKey)->Result<(),StoreError> {
        let path=format!("archive:{}",key.tid.0);
        let (v,mut content)=self.document(&path).await?.unwrap(); content["result"]=json!("corrupt");
        self.replace(&path,Some(v),content).await?; Ok(())
    }
    pub async fn archive(&self, key: &RoundKey, text: &str) -> Result<(), StoreError> {
        self.validate(key)?;
        self.get(key).await?.ok_or_else(|| error("not_accepted"))?;
        let result = json!(text);
        let content = json!({"key":key,"result":result,"digest":digest(&result)?.0});
        let path = format!("archive:{}", key.tid.0);
        match self.document(&path).await? {
            Some((_, old)) if old == content => Ok(()),
            Some(_) => Err(error("archive_conflict")),
            None => if self.replace(&path, None, content).await? { Ok(()) } else { Err(dependency("archive_race")) },
        }
    }
    pub async fn finish(&self, key: &RoundKey) -> Result<(), StoreError> {
        self.validate(key)?;
        let a = self.acquired(&key.sid).await?;
        let mut state = a.envelope.checkpoint.runner_state.value.clone();
        let previous=records(&state)?.iter().take_while(|r|
            r["accepted"]["input"]["key"]!=encode(key).unwrap())
            .filter_map(|r|r["feed_permission"]["snapshot"]["snapshot_event_id"].as_array().map(|_|r["feed_permission"]["snapshot"]["snapshot_event_id"].clone()))
            .last();
        let r = matching(&mut state, key)?;
        if !r["terminal"].is_null() { return Ok(()); }
        let archive_key = format!("archive:{}", key.tid.0);
        let (_, archive) = self.document(&archive_key).await?.ok_or_else(|| dependency("archive_missing"))?;
        if archive["key"] != encode(key)? { return Err(error("archive_scope")); }
        let result_digest = digest(&archive["result"])?;
        if archive["digest"] != json!(result_digest.0) { return Err(error("archive_digest")); }
        // Fixture completion is explicitly recorded by the simulated receiver,
        // not inferred from having sent a request. Tests can leave it unresolved.
        if r["dispatch_intent"] == true {
            let stopped=self.document(&format!("stopped:{}",key.tid.0)).await?;
            if stopped.map(|(_,v)|v) != Some(encode(key)?) { return Err(dependency("stop_unconfirmed")); }
        }
        let closure_key = format!("closure:{}", key.tid.0);
        let closure = json!({"key":key,"stopped":true,"dispatched":r["dispatched"]});
        let closure_digest = digest(&closure)?;
        if let Some((_, old)) = self.document(&closure_key).await? {
            if old != closure { return Err(error("closure_conflict")); }
        } else if !self.replace(&closure_key, None, closure).await? { return Err(dependency("closure_race")); }
        let seq = a.envelope.checkpoint.commit_seq.0 + 1;
        let proof=TerminalProof { schema_version: RoundSchemaVersion::V1,
            key:key.clone(), commit_id:CommitId(format!("terminal-{seq}")), commit_seq:CommitSeq(seq),
            status:TerminalStatus::Completed, result_ref:BlobRef { key:archive_key, digest:result_digest },
            closure_ref:BlobRef { key:closure_key,digest:closure_digest } };
        r["feed_permission"]=feed::permission(key,&proof,archive["result"].clone(),previous)?;
        r["terminal"]=encode(&proof)?;
        // Retained record is part of the same checkpoint CAS: both proof and
        // append/publish obligations survive the next head and owner seal.
        self.commit(a,state,"terminal").await
    }
    pub async fn stop_remote(&self, key: &RoundKey) -> Result<(), StoreError> {
        let path = format!("stopped:{}",key.tid.0);
        let content = encode(key)?;
        match self.document(&path).await? {
            Some((_, old)) if old == content => Ok(()),
            Some(_) => Err(error("stop_identity")),
            None => if self.replace(&path,None,content).await? { Ok(()) } else { Err(dependency("stop_race")) },
        }
    }
    pub async fn append_feed(&self, key: &RoundKey) -> Result<(), StoreError> {
        let permit=self.feed_permission(key).await?;
        self.append_permitted(&permit).await
    }
    pub async fn publish_snapshot(&self,key:&RoundKey) -> Result<(),StoreError> {
        let permit=self.feed_permission(key).await?;
        self.publish_permitted(&permit).await
    }
    pub async fn deliveries(&self) -> Result<Vec<RoundKey>,StoreError> {
        let mut delivered=vec![];
        for key in self.keys().await? {
            if self.document(&format!("sink:{}",key.tid.0)).await?.is_some() { delivered.push(key); }
        }
        Ok(delivered)
    }
    pub async fn published(&self) -> Result<Vec<RoundKey>,StoreError> {
        let mut result=vec![];
        for key in self.keys().await? {
            if self.document(&format!("feed-snapshot:{}",key.tid.0)).await?.is_some() { result.push(key); }
        }
        Ok(result)
    }
}
