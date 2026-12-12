//! Owner-only projections. A cached value never outlives the read transaction.
use super::*;
use axum::{extract::State, http::HeaderMap};
use rusqlite::{params, Statement};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use tokio::sync::Semaphore;

const MAX_REQUESTS: usize = 10_000;
const MAX_WINDOW: usize = 256 * 1024;
const MAX_REPLY: usize = 24 * 1024 * 1024;
const CACHE_ENTRIES: usize = 128;
const CACHE_BYTES: usize = 2 * 1024 * 1024;
static READERS: Semaphore = Semaphore::const_new(2);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    requests: Vec<Item>,
    #[serde(default = "enabled")]
    reuse: bool,
    #[serde(default)]
    compact: bool,
}
fn enabled() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Item {
    id: String,
    conversation_id: String,
    turns: Option<u16>,
}

#[derive(Serialize)]
struct Message<'a> {
    seq_no: i64,
    sender_role: &'a str,
    content: &'a str,
}

// The left join distinguishes an owned empty conversation from an unknown one.
// Older unarchived rows stay in the source. This read is not a compaction policy.
const RECENT: &str = "SELECT m.seq_no, m.sender_role, m.content
    FROM conversations c LEFT JOIN messages m
      ON m.conversation_id=c.conversation_id
     AND m.seq_no >= COALESCE((
         SELECT seq_no FROM messages WHERE conversation_id=?2
         AND sender_role IN ('user','run_receipt')
         ORDER BY seq_no DESC LIMIT 1 OFFSET ?3),0)
    WHERE c.workspace_id=?1 AND c.conversation_id=?2 ORDER BY m.seq_no";

fn too_large() -> ApiError {
    ApiError(
        StatusCode::PAYLOAD_TOO_LARGE,
        "reduce the batch or transcript window".into(),
    )
}

fn encode(out: &mut Vec<u8>, value: impl Serialize) -> Api<()> {
    serde_json::to_writer(out, &value)
        .map_err(|_| ApiError(StatusCode::INTERNAL_SERVER_ERROR, "encoding failed".into()))
}

fn window(stmt: &mut Statement<'_>, workspace: &str, id: &str, turns: u16) -> Api<Vec<u8>> {
    let mut rows = stmt.query(params![workspace, id, turns - 1])?;
    let mut out = vec![b'['];
    let mut found = false;
    while let Some(row) = rows.next()? {
        found = true;
        let Some(seq_no) = row.get::<_, Option<i64>>(0)? else {
            break;
        };
        let text = |i: usize| {
            row.get_ref(i)?.as_str().map_err(|_| {
                ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "invalid transcript".into(),
                )
            })
        };
        let sender_role = text(1)?;
        let content = text(2)?;
        if out.len() + content.len() + sender_role.len() > MAX_WINDOW {
            return Err(too_large());
        }
        if out.len() > 1 {
            out.push(b',');
        }
        encode(
            &mut out,
            Message {
                seq_no,
                sender_role,
                content,
            },
        )?;
        if out.len() + 1 > MAX_WINDOW {
            return Err(too_large());
        }
    }
    if !found {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "unknown conversation".into(),
        ));
    }
    out.push(b']');
    Ok(out)
}

fn render(db: &mut Connection, workspace: &str, batch: &Batch) -> Api<Vec<u8>> {
    if batch.requests.is_empty() || batch.requests.len() > MAX_REQUESTS {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "expected 1..10000 requests".into(),
        ));
    }
    let mut ids = HashSet::new();
    for item in &batch.requests {
        validate_id(&item.id)?;
        validate_id(&item.conversation_id)?;
        if !ids.insert(&item.id) || item.turns.unwrap_or(8) > 100 {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "duplicate request id or turns above 100".into(),
            ));
        }
    }

    drop(ids);
    db.pragma_update(None, "query_only", true)?;
    let tx = db.transaction()?;
    tarla_memory::verify_workspace(&tx, workspace)?;
    let rev: i64 = tx.query_row(
        "SELECT COALESCE(MAX(rev),0) FROM sync_ledger WHERE workspace_id=?1",
        [workspace],
        |r| r.get(0),
    )?;
    let mut stmt = tx.prepare(RECENT)?;
    let mut out = br#"{"results":["#.to_vec();
    let mut expanded = out.len();
    // Only request references, no messages. Keep wire format independent of cache admission.
    let mut first_ids = HashMap::new();
    let mut cache: HashMap<(&str, u16), Box<[u8]>> = HashMap::new();
    let mut cache_bytes = 0;
    let mut hits = 0;
    for (i, item) in batch.requests.iter().enumerate() {
        let start = out.len();
        let turns = item.turns.unwrap_or(8).max(1);
        let key = (item.conversation_id.as_str(), turns);
        if i != 0 {
            out.push(b',');
        }
        out.extend_from_slice(br#"{"id":"#);
        encode(&mut out, &item.id)?;
        out.extend_from_slice(br#","conversation_id":"#);
        encode(&mut out, &item.conversation_id)?;
        out.extend_from_slice(br#","turns":"#);
        encode(&mut out, turns)?;
        let bytes: Cow<'_, [u8]> = if let Some(bytes) = cache.get(&key) {
            hits += 1;
            Cow::Borrowed(bytes)
        } else {
            Cow::Owned(window(&mut stmt, workspace, key.0, turns)?)
        };
        // Count the exact escaped JSON of the full representation, including the closing brace.
        const MESSAGES: &[u8] = br#","messages":"#;
        expanded += out.len() - start + MESSAGES.len() + bytes.len() + 1;
        if expanded > MAX_REPLY {
            return Err(too_large());
        }
        if let Some(first) = first_ids.get(&key) {
            out.extend_from_slice(br#","same_as":"#);
            encode(&mut out, first)?;
        } else {
            if batch.compact {
                first_ids.insert(key, item.id.as_str());
            }
            out.extend_from_slice(MESSAGES);
            out.extend_from_slice(&bytes);
        }
        if let Cow::Owned(bytes) = bytes {
            // A full cache only prevents admission. It never suppresses an output.
            if batch.reuse
                && cache.len() < CACHE_ENTRIES
                && cache_bytes + bytes.len() <= CACHE_BYTES
            {
                cache_bytes += bytes.len();
                cache.insert(key, bytes.into_boxed_slice());
            }
        }
        out.push(b'}');
        if out.len() > MAX_REPLY {
            return Err(too_large());
        }
    }
    let cache_entries = cache.len();
    drop(cache);
    drop(first_ids);
    drop(stmt);
    tx.commit()?;
    let trailer_start = out.len();
    out.extend_from_slice(br#"],"workspace_id":"#);
    encode(&mut out, workspace)?;
    out.extend_from_slice(br#","snapshot_rev":"#);
    encode(&mut out, rev)?;
    out.extend_from_slice(br#","stats":"#);
    encode(
        &mut out,
        json!({
            "requests": batch.requests.len(),
            "queries": batch.requests.len() - hits,
            "cache_hits": hits,
            "cache_entries": cache_entries,
            "cache_bytes": cache_bytes
        }),
    )?;
    out.push(b'}');
    expanded += out.len() - trailer_start;
    if out.len() > MAX_REPLY || expanded > MAX_REPLY {
        return Err(too_large());
    }
    Ok(out)
}

pub async fn recent(
    State(s): State<S>,
    headers: HeaderMap,
    Json(batch): Json<Batch>,
) -> Api<Response> {
    // client_auth already checked the owner credential. Respect an explicit downgrade.
    if headers
        .get_all("x-tarla-ctl-role")
        .iter()
        .any(|r| r.as_bytes() != b"master")
    {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "owner access required".into(),
        ));
    }
    let permit = READERS
        .try_acquire()
        .map_err(|_| ApiError(StatusCode::TOO_MANY_REQUESTS, "batch readers busy".into()))?;
    let bytes = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let result = render(&mut s.db()?, s.id(), &batch)?;
        if s.retired.load(std::sync::atomic::Ordering::Acquire) {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "authority changed; reconnect".into(),
            ));
        }
        Ok(result)
    })
    .await
    .map_err(|_| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "batch reader stopped".into(),
        )
    })??;
    Ok((
        [
            ("content-type", "application/json"),
            ("cache-control", "no-store"),
        ],
        bytes,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Result<Connection> {
        let db = tarla_memory::open(Path::new(":memory:"), "local")?;
        db.execute_batch(
            "INSERT INTO conversations(conversation_id,workspace_id,created_at,updated_at)
               VALUES ('a','local',1,1),('b','other',1,1),('empty','local',1,1);
             INSERT INTO messages(conversation_id, channel_type, source_msg_id, sender_role, content, compacted_into, created_at)
               VALUES ('a','test','1','tool','prefix',NULL,1),
                      ('a','test','2','user','earlier',NULL,1),
                      ('b','test','3','user','foreign',NULL,1),
                      ('a','test','4','run_receipt','résumé','archive',1),
                      ('a','test','5','assistant','final',NULL,1),
                      ('b','test','6','user','another foreign row',NULL,1);",
        )?;
        Ok(db)
    }

    fn batch(input: &[(&str, u16)]) -> Batch {
        Batch {
            requests: input
                .iter()
                .enumerate()
                .map(|(i, (c, n))| Item {
                    id: i.to_string(),
                    conversation_id: c.to_string(),
                    turns: Some(*n),
                })
                .collect(),
            reuse: true,
            compact: false,
        }
    }

    #[test]
    fn anchors_match_the_archive_and_zero_normalizes_to_one() -> Result<()> {
        let mut db = fixture()?;
        let args = batch(&[("a", 0), ("a", 1), ("a", 2), ("a", 3), ("empty", 1)]);
        let bytes = render(&mut db, "local", &args).map_err(|e| anyhow!(e.1))?;
        let value: Value = serde_json::from_slice(&bytes)?;
        let rows = &value["results"];
        assert_eq!(rows[0]["messages"], rows[1]["messages"]);
        assert_eq!(rows[0]["messages"][0]["seq_no"], 4);
        assert_eq!(rows[0]["messages"][1]["content"], "final");
        assert_eq!(rows[2]["messages"][0]["seq_no"], 2);
        assert_eq!(rows[3]["messages"].as_array().unwrap().len(), 4);
        assert_eq!(rows[4]["messages"], json!([]));
        assert_eq!(value["snapshot_rev"], 5);
        assert_eq!(value["stats"]["cache_hits"], 1);
        assert_eq!(value["stats"]["queries"], 4);
        Ok(())
    }

    #[test]
    fn rejects_foreign_and_missing_conversations_identically() -> Result<()> {
        let mut db = fixture()?;
        for target in ["b", "absent"] {
            let bad = batch(&[("a", 1), (target, 1)]);
            assert_eq!(
                render(&mut db, "local", &bad).unwrap_err().0,
                StatusCode::NOT_FOUND
            );
        }
        Ok(())
    }

    #[test]
    fn serialized_limits_count_json_escaping() -> Result<()> {
        let mut db = fixture()?;
        db.execute("INSERT INTO messages(conversation_id, channel_type, source_msg_id, sender_role, content, created_at)
            VALUES ('a','test','7','user',?1,1)", ["\n".repeat(MAX_WINDOW/2)])?;
        assert_eq!(
            render(&mut db, "local", &batch(&[("a", 1)])).unwrap_err().0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        Ok(())
    }

    #[test]
    fn compact_references_only_the_first_full_window_even_without_cache() -> Result<()> {
        let mut db = fixture()?;
        let mut args = batch(&[("a", 0), ("a", 2), ("a", 1), ("a", 1), ("a", 2)]);
        args.compact = true;
        args.reuse = false;
        let bytes = render(&mut db, "local", &args).map_err(|e| anyhow!(e.1))?;
        let value: Value = serde_json::from_slice(&bytes)?;
        let rows = &value["results"];
        assert_eq!(rows[0]["messages"][0]["seq_no"], 4);
        assert_eq!(rows[1]["messages"][0]["seq_no"], 2);
        assert_eq!(rows[2]["same_as"], "0");
        assert_eq!(rows[3]["same_as"], "0");
        assert_eq!(rows[4]["same_as"], "1");
        assert!(rows[2].get("messages").is_none());
        assert_eq!(value["stats"]["queries"], 5);
        assert_eq!(value["stats"]["cache_entries"], 0);
        Ok(())
    }

    #[test]
    fn compact_rejects_oversize_after_expanding_escaped_content() -> Result<()> {
        let mut db = fixture()?;
        db.execute("INSERT INTO messages(conversation_id, channel_type, source_msg_id, sender_role, content, created_at)
            VALUES ('a','test','7','user',?1,1)", ["\n".repeat(100_000)])?;
        let mut args = batch(&[("a", 1); 126]);
        args.compact = true;
        assert_eq!(
            render(&mut db, "local", &args).unwrap_err().0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        args.requests.pop();
        let bytes = render(&mut db, "local", &args).map_err(|e| anyhow!(e.1))?;
        assert!(bytes.len() < MAX_WINDOW);
        Ok(())
    }
}
