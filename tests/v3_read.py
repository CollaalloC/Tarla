"""Owner-only recent transcripts. Exercise the same 10,000 ordered reads with and without reuse."""
import contextlib
import hashlib
import hmac
import json
import secrets
import sqlite3
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request

from acceptance import HTTP, Node


def post(node, payload, *, status=200, token=None, extra=None):
    headers = {
        "Authorization": "Bearer " + (token or node.token),
        "X-Tarla-Workspace": node.workspace,
        "Content-Type": "application/json",
    }
    headers.update(extra or {})
    request = Request(node.url + "/v3/recent", json.dumps(payload).encode(), headers)
    try:
        with HTTP.open(request, timeout=30) as response:
            assert response.status == status, (response.status, status)
            assert response.headers["Cache-Control"] == "no-store"
            return json.load(response)
    except HTTPError as exc:
        with exc:
            assert exc.code == status, (exc.code, status, exc.read()[:256])
            assert b'"results":' not in exc.read()


def item(i, conv, turns=8):
    return {"id": str(i), "conversation_id": conv, "turns": turns}


def expand(rows):
    """Validate and expand only direct references to earlier full windows in this batch."""
    first = {}
    for row in rows:
        key = (row["conversation_id"], row["turns"])
        if key in first:
            original = first[key]
            reference = row.pop("same_as")
            assert "messages" not in row and reference == original["id"]
            row["messages"] = original["messages"]
        else:
            assert "same_as" not in row and isinstance(row["messages"], list)
            first[key] = row


def add_message(db, conv, source, role, content):
    cur = db.execute(
        "INSERT INTO messages(conversation_id,channel_type,source_msg_id,sender_role,content,created_at)"
        " VALUES (?,'v3-read',?,?,?,1)", (conv, source, role, content)
    )
    return {"seq_no": cur.lastrowid, "sender_role": role, "content": content}


def run(node):
    db_file = node.dir / "state.db"
    expected = {}
    with contextlib.closing(sqlite3.connect(db_file)) as db, db:
        db.executemany(
            "INSERT INTO conversations(conversation_id,workspace_id,created_at,updated_at)"
            " VALUES (?,?,1,1)", [(f"c{i}", node.workspace) for i in range(130)]
        )
        for i in range(100):
            conv = f"c{i}"
            records = [
                add_message(db, conv, f"{conv}-{j}", "user" if j % 2 == 0 else "assistant",
                            f'回合 {j // 2} "{conv}"\n')
                for j in range(48)
            ]
            expected[conv] = records[-16:]
        for i in range(100, 112):
            add_message(db, f"c{i}", f"large-{i}", "user", "A" * 200_000)
        add_message(db, "c112", "oversize", "user", "B" * 262_144)

    requests = [item(i, f"c{i%100}") for i in range(10_000)]
    digests = []
    for reuse, compact in [(False, False), (True, False), (True, True)]:
        payload = {"requests": requests, "reuse": reuse}
        if compact:
            payload["compact"] = True
        started = time.monotonic()
        response = post(node, payload)
        results = response["results"]
        if compact:
            expand(results)
        elapsed = time.monotonic() - started
        assert len(results) == len(requests)
        assert response["workspace_id"] == node.workspace
        for item_in, item_out in zip(requests, results):
            assert item_out == {**item_in, "messages": expected[item_in["conversation_id"]]}
        stats = response["stats"]
        assert stats["requests"] == 10_000
        assert stats["queries"] == (100 if reuse else 10_000)
        assert stats["cache_hits"] == (9900 if reuse else 0)
        assert stats["cache_entries"] == (100 if reuse else 0)
        assert 0 <= stats["cache_bytes"] <= 2 * 1024**2
        digests.append(hashlib.sha256(json.dumps(results, ensure_ascii=False).encode()).hexdigest())
        print(f"recent reuse={reuse} compact={compact} elapsed={elapsed:.3f}s "
              f"queries={stats['queries']} digest={digests[-1]}")
        del results, response
    assert len(set(digests)) == 1

    sample = {"requests": [item(0, "c0")]}
    previous = post(node, sample)
    with contextlib.closing(sqlite3.connect(db_file)) as db, db:
        added = add_message(db, "c0", "late", "user", "changed")
    current = post(node, sample)
    assert current["snapshot_rev"] > previous["snapshot_rev"]
    assert current["results"][0]["messages"][-1] == added
    assert current["stats"]["cache_hits"] == 0
    post(node, sample, token="invalid", status=401)
    worker_data = b"\0".join([b"tarla/ctl/v2", node.workspace.encode(), b"worker", b"bot", b"run"])
    worker_sig = hmac.digest(node.token.encode(), worker_data, "sha256").hex()
    post(node, sample, token=f"ctl2.worker.bot.run.{worker_sig}", status=401)
    post(node, sample, extra={"X-Tarla-Ctl-Role": "worker"}, status=403)
    post(node, sample, extra={"X-Tarla-Workspace": "elsewhere"}, status=409)
    post(node, {"requests": []}, status=400)
    post(node, {"requests": requests + [item(10_000, "c0")]}, status=400)
    post(node, {"requests": [item(1, "c0"), item(1, "c1")]}, status=400)
    post(node, {"requests": [item(1, "c0/invalid")]}, status=400)
    post(node, {"requests": [dict(item(1, "c0"), workspace_id="elsewhere")]}, status=422)
    post(node, {"requests": [item(1, "c0", 101)]}, status=400)
    post(node, {"requests": [item(1, "c0"), item(2, "missing")]}, status=404)
    post(node, {"requests": [item(1, "c112")]}, status=413)
    post(node, {"requests": [item(i, "c100") for i in range(130)]}, status=413)
    post(node, {"requests": [item(i, "c100") for i in range(130)], "compact": True}, status=413)
    heavy = post(node, {"requests": [item(i, f"c{100+i%12}") for i in range(24)]})
    assert heavy["stats"]["cache_entries"] == 10
    assert heavy["stats"]["cache_bytes"] <= 2 * 1024**2
    assert len(heavy["results"]) == 24
    assert all(len(r["messages"][0]["content"]) == 200_000 for r in heavy["results"])
    many = post(node, {"compact": True,
                       "requests": [item(i, f"c{i%100}", 1 + i//100) for i in range(200)]
                                   + [item(200, "c0", 1), item(201, "c99", 2)]})
    assert many["stats"]["cache_entries"] == 128
    assert many["stats"]["cache_hits"] == 1
    assert many["stats"]["queries"] == 201
    assert len(many["results"]) == 202
    assert many["results"][-1]["same_as"] == "199"
    expand(many["results"])
    print("PASS V3 recent sorting, exact bytes, bounded reuse, isolation, invalidation and rejection")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    with tempfile.TemporaryDirectory(prefix="tarla-read-") as root:
        n = Node(Path(root) / "chief", "chief", "supervisor_and_executor")
        try:
            n.start(secrets.token_hex(32))
            run(n)
        finally:
            n.stop()
