//! A delivery is a small, bounded projection. The immutable requests and receipts
//! are the audit trail. Only a local V2 run can contribute, never a caller-supplied bot ID.
use super::*;
use axum::{extract::State, http::HeaderMap};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use tarla_botflow::ResolvedTarget;

const LEASE: i64 = 900;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    id: String,
    objective: String,
    scope: String,
    #[serde(default)]
    after: Vec<String>,
    assignee: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct Step {
    #[serde(flatten)]
    spec: Spec,
    status: String,
    epoch: u64,
    bot: Option<String>,
    run_id: Option<String>,
    expires: i64,
    submit_rev: Option<i64>,
    sha256: Option<String>,
    artifact: Option<String>,
    evidence: Option<String>,
}

impl Step {
    fn reset(&mut self, status: &str) {
        self.status = status.into();
        self.bot = None;
        self.run_id = None;
        self.expires = 0;
        self.submit_rev = None;
        self.sha256 = None;
        self.artifact = None;
        self.evidence = None;
    }
}

#[derive(Deserialize, Serialize)]
struct Board {
    id: String,
    requirement: u64,
    goal: String,
    acceptance: String,
    status: String,
    mode: String,
    members: BTreeSet<String>,
    max_launches: u64,
    launches: u64,
    steps: Vec<Step>,
    facts: Vec<Value>,
    rev: i64,
}

fn conflict(message: &str) -> ApiError {
    ApiError(StatusCode::CONFLICT, message.into())
}

fn forbidden() -> ApiError {
    ApiError(StatusCode::FORBIDDEN, "delivery permission denied".into())
}

fn require(ok: bool, message: &str) -> Api<()> {
    if ok {
        Ok(())
    } else {
        Err(conflict(message))
    }
}

fn field<'a>(v: &'a Value, name: &str, max: usize) -> Result<&'a str> {
    let text = string(v, name)?;
    anyhow::ensure!(text.len() <= max, "{name} too long");
    Ok(text)
}

fn valid_scope(scope: &str) -> bool {
    scope == "@read"
        || (scope.len() <= 256
            && scope.split('/').all(|part| {
                !matches!(part, "" | "." | "..")
                    && !part.ends_with('.')
                    && part.bytes().all(|c| {
                        c.is_ascii_lowercase() || c.is_ascii_digit() || b"._-".contains(&c)
                    })
            }))
}

fn overlaps(a: &str, b: &str) -> bool {
    fn below(a: &str, b: &str) -> bool {
        a.strip_prefix(b).is_some_and(|rest| rest.starts_with('/'))
    }
    a != "@read" && b != "@read" && (a == b || below(a, b) || below(b, a))
}

fn local_member(s: &Service, bot: &str) -> Result<()> {
    validate_id(bot)?;
    let spec = s.botflow.as_ref().context("botflow required")?;
    let def = spec.bot(bot).context("unknown member")?;
    anyhow::ensure!(
        s.can_execute() && !bot.contains('.') && !def.targets.is_empty(),
        "local bot required"
    );
    for target in def.targets.iter().chain(def.verify_before_done.iter()) {
        anyhow::ensure!(
            spec.resolve_target(target)?.node_id == s.node(),
            "only local targets allowed"
        );
    }
    Ok(())
}

impl Board {
    fn create(s: &Service, v: &Value) -> Result<Self> {
        let members: Vec<String> = serde_json::from_value(v["members"].clone())?;
        let mode = string(v, "mode")?;
        anyhow::ensure!(
            matches!(mode, "single" | "assigned" | "ordered" | "open"),
            "invalid mode"
        );
        anyhow::ensure!(
            (1..=32).contains(&members.len()) && (mode != "single" || members.len() == 1),
            "invalid members"
        );
        for m in &members {
            local_member(s, m)?;
        }
        let max_launches = match v.get("max_launches") {
            Some(limit) => limit.as_u64().context("invalid max_launches")?,
            None => 16,
        };
        anyhow::ensure!((1..=128).contains(&max_launches), "invalid max_launches");
        let mut board = Self {
            id: string(v, "id")?.into(),
            requirement: 1,
            goal: field(v, "goal", 8192)?.into(),
            acceptance: field(v, "acceptance", 8192)?.into(),
            status: "active".into(),
            mode: mode.into(),
            members: members.iter().cloned().collect(),
            max_launches,
            launches: 0,
            steps: vec![],
            facts: vec![],
            rev: 0,
        };
        anyhow::ensure!(board.members.len() == members.len(), "duplicate members");
        for item in v["steps"].as_array().context("steps required")? {
            board.add(item, false)?;
        }
        anyhow::ensure!(!board.steps.is_empty(), "at least one step required");
        Ok(board)
    }

    fn add(&mut self, item: &Value, proposed: bool) -> Result<()> {
        let spec: Spec = serde_json::from_value(item.clone())?;
        validate_id(&spec.id)?;
        anyhow::ensure!(
            self.steps.len() < 64 && !self.steps.iter().any(|x| x.spec.id == spec.id),
            "too many or duplicate steps"
        );
        anyhow::ensure!(
            !spec.objective.trim().is_empty()
                && spec.objective.len() <= 2048
                && valid_scope(&spec.scope),
            "invalid objective or scope"
        );
        anyhow::ensure!(
            !proposed || (self.mode == "open" && spec.scope == "@read" && spec.assignee.is_none()),
            "only unassigned read proposals in open mode"
        );
        anyhow::ensure!(
            spec.assignee
                .as_ref()
                .is_none_or(|m| self.members.contains(m))
                && (self.mode != "assigned" || spec.assignee.is_some()),
            "invalid assignee"
        );
        // Only backward edges are allowed, so cycles are impossible.
        anyhow::ensure!(
            spec.after.len() <= 64
                && spec
                    .after
                    .iter()
                    .all(|id| self.steps.iter().any(|x| x.spec.id == *id)),
            "unknown prerequisite"
        );
        self.steps.push(Step {
            spec,
            status: "ready".into(),
            epoch: 0,
            bot: None,
            run_id: None,
            expires: 0,
            submit_rev: None,
            sha256: None,
            artifact: None,
            evidence: None,
        });
        Ok(())
    }

    fn position(&self, v: &Value) -> Api<usize> {
        let id = string(v, "step")?;
        self.steps
            .iter()
            .position(|x| x.spec.id == id)
            .ok_or_else(|| conflict("unknown step"))
    }

    fn current(&self, v: &Value) -> Api<()> {
        require(
            self.status == "active" && v["requirement"].as_u64() == Some(self.requirement),
            "closed delivery or stale requirement",
        )
    }

    fn claim(&mut self, db: &Connection, v: &Value, bot: &str, run: &str) -> Api<()> {
        let i = self.position(v)?;
        let step = &self.steps[i];
        require(
            matches!(step.status.as_str(), "ready" | "rework")
                && step.spec.assignee.as_deref().is_none_or(|m| m == bot),
            "step unavailable",
        )?;
        for prev in &self.steps[..i] {
            if self.mode == "ordered" || step.spec.after.contains(&prev.spec.id) {
                require(prev.status == "accepted", "prerequisite not accepted")?;
            }
        }
        require(
            !self.steps.iter().any(|x| x.run_id.as_deref() == Some(run)),
            "one step per launch",
        )?;
        let mut stmt = db.prepare("SELECT scope FROM delivery_locks WHERE scope!='@read'")?;
        if step.spec.scope != "@read" {
            for row in stmt.query_map([], |r| r.get::<_, String>(0))? {
                require(
                    !overlaps(&row?, &step.spec.scope),
                    "write scope already held",
                )?;
            }
        }
        db.execute(
            "INSERT INTO delivery_locks VALUES(?1,?2,?3,?4)",
            params![self.id, step.spec.id, step.spec.scope, run],
        )?;
        let step = &mut self.steps[i];
        step.reset("claimed");
        step.epoch += 1;
        step.bot = Some(bot.into());
        step.run_id = Some(run.into());
        step.expires = now() + LEASE;
        Ok(())
    }

    fn update_step(&mut self, db: &Connection, v: &Value, actor: &str) -> Api<()> {
        let i = self.position(v)?;
        let x = &mut self.steps[i];
        require(Some(x.epoch) == v["epoch"].as_u64(), "stale epoch")?;
        let run = x.run_id.as_deref().ok_or_else(|| conflict("no holder"))?;
        let action = string(v, "action")?;
        if action == "check" || action == "recover" {
            let state: String = db.query_row(
                "SELECT observed_state FROM runs WHERE run_id=?1",
                [run],
                |r| r.get(0),
            )?;
            require(
                tarla_botflow::is_terminal_run_state(&state),
                "wait for run termination",
            )?;
            let evidence = field(v, "evidence", 4096)?.to_owned();
            if action == "check" {
                require(
                    x.status == "submitted"
                        && x.submit_rev == v["submit_rev"].as_i64()
                        && x.sha256.as_deref() == v["sha256"].as_str(),
                    "stale submission or digest",
                )?;
                let ok = v["ok"].as_bool().context("ok must be boolean")?;
                let code = v["exit_code"]
                    .as_i64()
                    .context("exit_code must be an integer")?;
                x.status = if ok && code == 0 && state == "succeeded" {
                    "accepted"
                } else {
                    "rework"
                }
                .into();
            } else {
                require(
                    matches!(x.status.as_str(), "claimed" | "returning"),
                    "only a stranded claim can be recovered",
                )?;
                x.status = "rework".into();
            }
            x.evidence = Some(evidence);
        } else {
            require(
                x.status == "claimed" && run == actor && x.expires > now(),
                "claim expired or held by another run",
            )?;
            match action {
                "submit" => {
                    let artifact = field(v, "artifact", 32768)?;
                    x.sha256 = Some(format!("{:x}", Sha256::digest(artifact.as_bytes())));
                    x.artifact = Some(artifact.into());
                    x.submit_rev = Some(self.rev);
                    x.status = "submitted".into();
                    return Ok(());
                }
                "renew" => {
                    require(x.expires <= now() + LEASE / 2, "lease not yet due")?;
                    x.expires = now() + LEASE;
                    return Ok(());
                }
                "fail" | "release" => {
                    x.status = "returning".into();
                    x.evidence = Some(field(v, "evidence", 4096)?.into());
                    return Ok(());
                }
                _ => return Err(conflict("unexpected step action")),
            }
        }
        db.execute(
            "DELETE FROM delivery_locks WHERE id=?1 AND step=?2",
            params![self.id, x.spec.id],
        )?;
        if self.steps.iter().all(|x| x.status == "accepted") {
            self.status = "accepted".into();
        }
        Ok(())
    }
}

// Only release a returned scope after the action has actually stopped. This
// transaction also records the terminal state, so another worker cannot race it.
pub(super) fn finish_return(s: &Service, db: &Connection, run: &str) -> Result<()> {
    let Some(id) = db
        .query_row(
            "SELECT id FROM delivery_ops WHERE launch_run=?1",
            [run],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    else {
        return Ok(());
    };
    let mut b = load(db, &id).map_err(|e| anyhow!(e.1))?;
    if let Some(x) = b
        .steps
        .iter_mut()
        .find(|x| x.status == "returning" && x.run_id.as_deref() == Some(run))
    {
        x.status = "rework".into();
        db.execute(
            "DELETE FROM delivery_locks WHERE id=?1 AND step=?2 AND holder=?3",
            params![id, x.spec.id, run],
        )?;
        b.rev = revision(s, db, &json!({"action":"returned"}), &b)?;
        db.execute(
            "UPDATE delivery_goals SET body=?1 WHERE id=?2",
            params![serde_json::to_string(&b)?, id],
        )?;
    }
    Ok(())
}

fn load(db: &Connection, id: &str) -> Api<Board> {
    let body: Option<String> = db
        .query_row("SELECT body FROM delivery_goals WHERE id=?1", [id], |r| {
            r.get(0)
        })
        .optional()?;
    serde_json::from_str(
        &body.ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "unknown delivery".into()))?,
    )
    .map_err(|_| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid stored delivery".into(),
        )
    })
}

fn replay(db: &Connection, v: &Value, actor: &str) -> Api<Option<Value>> {
    let key = string(v, "op_id")?;
    validate_id(key)?;
    let old: Option<(String, String, String)> = db
        .query_row(
            "SELECT actor,request,receipt FROM delivery_ops WHERE id=?1 AND op_id=?2",
            params![string(v, "id")?, key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((owner, input, result)) = old {
        require(
            owner == actor
                && serde_json::from_str::<Value>(&input).context("invalid stored request")? == *v,
            "op_id reused for another operation",
        )?;
        let mut receipt: Value = serde_json::from_str(&result).context("invalid receipt")?;
        receipt["replayed"] = json!(true);
        return Ok(Some(receipt));
    }
    Ok(None)
}

fn revision(s: &Service, db: &Connection, v: &Value, board: &Board) -> Result<i64> {
    tarla_memory::record_sync_event(
        db,
        s.id(),
        "delivery_changed",
        &board.id,
        &json!({"action":v["action"],"requirement":board.requirement}),
        now(),
    )
}

fn save(db: &Connection, b: &Board, v: &Value, actor: &str, receipt: &Value) -> Result<()> {
    let body = serde_json::to_string(b)?;
    // Reserve space for terminal transitions and their evidence.
    let limit = if matches!(v["action"].as_str(), Some("submit" | "fact" | "propose")) {
        768 * 1024
    } else {
        1024 * 1024
    };
    anyhow::ensure!(body.len() <= limit, "delivery size limit");
    db.execute(
        "INSERT INTO delivery_goals(id,body) VALUES(?1,?2)
        ON CONFLICT(id) DO UPDATE SET body=excluded.body",
        params![b.id, body],
    )?;
    db.execute(
        "INSERT INTO delivery_ops(id,op_id,actor,request,receipt,launch_run,requirement)
        VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            b.id,
            string(v, "op_id")?,
            actor,
            v.to_string(),
            receipt.to_string(),
            receipt["run_id"].as_str(),
            b.requirement
        ],
    )?;
    Ok(())
}

// Invoked from the V2 writer transaction, before creating the run. Any later
// failure rolls back both the launch budget and the receipt. No fork before commit.
pub(super) fn bind_launch(
    s: &S,
    db: &Connection,
    v: &Value,
    run: &str,
    target: &ResolvedTarget,
) -> Result<()> {
    let bot = string(v, "bot")?;
    local_member(s, bot)?;
    let mut board = load(db, string(v, "id")?).map_err(|e| anyhow!(e.1))?;
    board.current(v).map_err(|e| anyhow!(e.1))?;
    anyhow::ensure!(
        board.members.contains(bot) && board.launches < board.max_launches,
        "member or budget unavailable"
    );
    let binding = bot_session::read_binding(db, bot)?.context("missing bot")?;
    anyhow::ensure!(
        target.node_id == s.node()
            && s.botflow
                .as_ref()
                .and_then(|spec| spec.bot(bot))
                .is_some_and(|def| def.targets.contains(&target.target_ref))
            && !binding.human_lease_active(now())
            && !bot_session::bot_has_active_run(db, &binding.conversation_id)?,
        "bot unavailable"
    );
    board.launches += 1;
    board.rev = revision(s, db, v, &board)?;
    let result = json!({"run_id":run,"bot_id":bot,"target_node_id":target.node_id,
        "target_template":target.template_name,"state":"accepted"});
    save(db, &board, v, "owner", &result)
}

fn worker_authorized(s: &Service, db: &Connection, v: &Value, bot: &str, run: &str) -> Api<()> {
    let active: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM delivery_ops o JOIN runs r ON r.run_id=o.launch_run
           JOIN delivery_goals g ON g.id=o.id JOIN bot_bindings b ON b.bot_id=?3
           WHERE o.id=?1 AND o.launch_run=?2 AND r.conversation_id='bot:'||?3
           AND r.supervisor_term=?4 AND r.workspace_id=?5 AND r.target_node_id=?6
           AND r.desired_state='running' AND r.observed_state='executing'
           AND COALESCE(b.human_lease_until,0)<=?7
           AND o.requirement=json_extract(g.body,'$.requirement')
           AND json_extract(g.body,'$.status')='active')",
        params![
            string(v, "id")?,
            run,
            bot,
            s.term(),
            s.id(),
            s.node(),
            now()
        ],
        |r| r.get(0),
    )?;
    if !active {
        return Err(forbidden());
    }
    Ok(())
}

fn apply(s: &S, db: &Connection, v: &Value, bot: &str, actor: &str) -> Api<Value> {
    let id = string(v, "id")?;
    let action = string(v, "action")?;
    let mut b = if action == "create" {
        require(
            !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM delivery_goals WHERE id=?1)",
                [id],
                |r| r.get(0),
            )?,
            "delivery already exists",
        )?;
        Board::create(s, v)?
    } else {
        let b = load(db, id)?;
        if action == "get" {
            return Ok(json!(b));
        }
        b.current(v)?;
        b
    };
    if matches!(action, "edit" | "cancel") {
        // Never reassign a tree while a previous worker may still be writing.
        let busy: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM delivery_ops o LEFT JOIN runs r ON r.run_id=o.launch_run
             WHERE o.id=?1 AND o.launch_run IS NOT NULL AND COALESCE(r.observed_state,'')
             NOT IN ('succeeded','failed','aborted','cancelled','canceled'))",
            [id],
            |r| r.get(0),
        )?;
        require(!busy, "stop linked actions before revising or canceling")?;
        db.execute("DELETE FROM delivery_locks WHERE id=?1", [id])?;
        if action == "edit" {
            b.goal = field(v, "goal", 8192)?.into();
            b.acceptance = field(v, "acceptance", 8192)?.into();
            b.requirement += 1;
            b.facts.clear();
            for step in &mut b.steps {
                step.reset("ready");
            }
        } else {
            b.status = "canceled".into();
        }
    }
    b.rev = revision(s, db, v, &b)?;
    match action {
        "create" | "edit" | "cancel" => {}
        "propose" => b.add(&v["proposal"], true)?,
        "fact" => {
            require(b.facts.len() < 64, "fact budget exhausted")?;
            b.facts
                .push(json!({"bot":bot,"run_id":actor,"text":field(v,"text",2048)?}));
        }
        "claim" => b.claim(db, v, bot, actor)?,
        _ => b.update_step(db, v, actor)?,
    }
    // Persist only the changed step's acknowledgement. 'get' is the full snapshot.
    let steps: Vec<_> = b
        .steps
        .iter()
        .filter(|x| Some(x.spec.id.as_str()) == v["step"].as_str())
        .map(|x| {
            json!({"id":x.spec.id,"epoch":x.epoch,"status":x.status,"expires":x.expires,
            "submit_rev":x.submit_rev,"sha256":x.sha256})
        })
        .collect();
    let receipt =
        json!({"id":id,"requirement":b.requirement,"status":b.status,"rev":b.rev,"steps":steps});
    save(db, &b, v, actor, &receipt)?;
    Ok(receipt)
}

fn execute(s: &S, v: &Value, principal: &v2_ctl::CtlPrincipal) -> Api<Value> {
    let _guard = s
        .authority_change
        .lock()
        .map_err(|_| conflict("authority unavailable"))?;
    let id = string(v, "id")?;
    validate_id(id)?;
    let action = string(v, "action")?;
    let worker = principal.role == v2_ctl::CtlRole::Worker;
    let actor = if worker {
        principal.run_id.as_deref().ok_or_else(forbidden)?
    } else {
        "owner"
    };
    match action {
        "get" => {}
        "create" | "check" | "recover" | "edit" | "cancel" | "launch" if !worker => {}
        "claim" | "renew" | "submit" | "release" | "fail" | "fact" | "propose" if worker => {}
        _ => return Err(forbidden()),
    }
    let mut db = s.db()?;
    if action == "launch" {
        if let Some(r) = replay(&db, v, actor)? {
            return Ok(r);
        }
        let bot = string(v, "bot")?;
        let b = load(&db, id)?;
        b.current(v)?;
        if !b.members.contains(bot) {
            return Err(forbidden());
        }
        let objective=format!("Delivery {id}, requirement {}. Read the current goal and steps with tarla ctl --json delivery --input - (JSON {{\"id\":\"{id}\",\"action\":\"get\"}}). Claim one eligible step before work. Include id, requirement and unique op_id on changes. Submit step, epoch and artifact. Never self-approve.",b.requirement);
        return bot_session::send_goal(
            s,
            bot,
            &objective,
            vec![b.acceptance],
            None,
            None,
            None,
            0,
            Some(v),
        )
        .map_err(|e| conflict(&e.to_string()));
    }
    let tx = db.transaction_with_behavior(if action == "get" {
        TransactionBehavior::Deferred
    } else {
        TransactionBehavior::Immediate
    })?;
    if worker {
        worker_authorized(s, &tx, v, &principal.bot_id, actor)?;
    }
    if action != "get" {
        if let Some(r) = replay(&tx, v, actor)? {
            return Ok(r);
        }
    }
    let result = apply(s, &tx, v, &principal.bot_id, actor)?;
    tx.commit()?;
    if action != "get" {
        s.rev_wake.notify_waiters();
    }
    Ok(result)
}

pub async fn handle(State(s): State<S>, headers: HeaderMap, Json(v): Json<Value>) -> Api {
    let principal = v2_ctl::authenticate(&s, &headers)?;
    ensure_supervisor(&s)?;
    // A downgraded owner token with spoofed run headers is not a worker ticket.
    let token = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .unwrap_or("");
    if (principal.role == v2_ctl::CtlRole::Master) != secret_equal(token, &s.ws.token) {
        return Err(forbidden());
    }
    let receipt = tokio::task::spawn_blocking(move || execute(&s, &v, &principal))
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "delivery worker stopped".into(),
            )
        })??;
    Ok(Json(receipt))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_scopes_are_normalized_and_segment_aware() {
        for invalid in [
            "../src", "/src", "src//a", "src/./a", "src/..", "src/.", "SRC", "*", "src\\a", "src/",
            "src.",
        ] {
            assert!(!valid_scope(invalid));
        }
        assert!(overlaps("src/lib.rs", "src") && overlaps("src", "src/lib.rs"));
        assert!(!overlaps("src2", "src") && !overlaps("@read", "@read"));
    }
}
