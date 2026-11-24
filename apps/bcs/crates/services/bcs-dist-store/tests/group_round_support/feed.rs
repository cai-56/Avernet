//! Independent publication using immutable permission in the authoritative
//! checkpoint. Effects use their own CAS document; publishing never seals or
//! advances the execution checkpoint. References remain retained in this prototype.
use super::*;
use super::lifecycle::digest;

pub(super) fn permission(key:&RoundKey, proof:&TerminalProof, result:Value,
    previous:Option<Value>)->Result<Value,StoreError> {
    let events=json!([
        {"key":key,"id":[proof.commit_seq.0,1],"kind":"artifact","result":result},
        {"key":key,"id":[proof.commit_seq.0,2],"kind":"terminal","status":"completed"}
    ]);
    let snapshot=json!({"key":key,"result":result,"status":"completed",
        "source_commit":proof.commit_seq.0,"snapshot_event_id":[proof.commit_seq.0,2]});
    // T1 prototype tests small inline results. Reject before Completed when
    // internal encodings exceed the profile; no silent truncation/ref shortcut.
    for event in events.as_array().unwrap() {
        if serde_json::to_vec(event).unwrap().len()>128*1024 { return Err(error("feed_event_budget")); }
    }
    if serde_json::to_vec(&events).unwrap().len()>256*1024 { return Err(error("feed_batch_budget")); }
    let value=json!({"key":key,"commit_id":proof.commit_id,"source_commit":proof.commit_seq,
        "previous":previous,"events_digest":digest(&events)?,"snapshot_digest":digest(&snapshot)?,
        "events":events,"snapshot":snapshot});
    Ok(value)
}
impl Prototype {
    pub async fn feed_permission(&self,key:&RoundKey)->Result<Value,StoreError> {
        self.validate(key)?;
        let e=self.store.load(&key.sid).await?.ok_or_else(||dependency("checkpoint_missing"))?;
        let state=runner(&e.checkpoint)?;
        let encoded_key=encode(key)?;
        let permission = match records(state)?.iter().find(|r|
            r["accepted"]["input"]["key"]==encoded_key) {
            Some(record) => record["feed_permission"].clone(),
            None => {
                // 压缩后的轮次从摘要核验过的冷证明取许可。
                let entry = cold_list(state)?.iter().find(|entry| entry["tid"]==key.tid.0)
                    .ok_or_else(|| error("round_missing"))?;
                let Some(facts)=self.read_cold(entry).await? else {
                    return Err(dependency("cold_missing"));
                };
                facts.permission.unwrap_or(Value::Null)
            }
        };
        if permission.is_null() { return Err(error("no_permission")); }
        Ok(permission)
    }
    async fn verified_permission(&self,permit:&Value)->Result<RoundKey,StoreError> {
        let key:RoundKey=decode(permit["key"].clone())?;
        if self.feed_permission(&key).await?!=*permit { return Err(error("permission_mismatch")); }
        if encode(&digest(&permit["events"])?)?!=permit["events_digest"]
            || encode(&digest(&permit["snapshot"])?)?!=permit["snapshot_digest"] {
            return Err(error("permission_digest"));
        }
        Ok(key)
    }
    pub async fn append_permitted(&self,permit:&Value)->Result<(),StoreError> {
        let key=self.verified_permission(permit).await?;
        let path=format!("feed:{}",key.sid.0);
        for _ in 0..8 {
            let old=self.document(&path).await?;
            let (version,mut feed)=match old {Some((v,x))=>(Some(v),x),None=>(None,json!({"head":null,"batches":[]}))};
            let batches=feed["batches"].as_array().ok_or_else(||error("feed"))?;
            if let Some(existing)=batches.iter().find(|b|b["key"]==permit["key"]) {
                return if existing==permit {Ok(())} else {Err(error("feed_conflict"))};
            }
            if feed["head"]!=permit["previous"] {return Err(dependency("feed_predecessor"));}
            if batches.len()>=16 {return Err(dependency("feed_capacity"));}
            feed["head"]=permit["snapshot"]["snapshot_event_id"].clone();
            feed["batches"].as_array_mut().unwrap().push(permit.clone());
            if self.replace(&path,version,feed).await? {return Ok(());}
        }
        Err(dependency("feed_contention"))
    }
    pub async fn publish_permitted(&self,permit:&Value)->Result<(),StoreError> {
        let key=self.verified_permission(permit).await?;
        let (_,feed)=self.document(&format!("feed:{}",key.sid.0)).await?
            .ok_or_else(||dependency("append_required"))?;
        if !feed["batches"].as_array().ok_or_else(||error("feed"))?.iter().any(|b|b==permit) {
            return Err(dependency("append_required"));
        }
        let path=format!("feed-snapshot:{}",key.tid.0);
        match self.document(&path).await? {
            Some((_,value)) if value==permit["snapshot"]=>Ok(()),
            Some(_)=>Err(error("snapshot_conflict")),
            None=>if self.replace(&path,None,permit["snapshot"].clone()).await? {Ok(())}
                else {Err(dependency("snapshot_race"))},
        }
    }
    pub async fn feed_events(&self,sid:&Sid)->Result<Vec<Value>,StoreError> {
        let Some((_,feed))=self.document(&format!("feed:{}",sid.0)).await? else {return Ok(vec![])};
        let mut events=vec![];
        for b in feed["batches"].as_array().ok_or_else(||error("feed"))? {
            events.extend(b["events"].as_array().ok_or_else(||error("events"))?.clone());
        }
        Ok(events)
    }
    pub async fn feed_snapshot(&self,key:&RoundKey)->Result<Value,StoreError> {
        self.validate(key)?;
        self.document(&format!("feed-snapshot:{}",key.tid.0)).await?
            .map(|(_,v)|v).ok_or_else(||dependency("snapshot_missing"))
    }
}
