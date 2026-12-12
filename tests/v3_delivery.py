"""Exercise V3 with a real daemon, local V2 worker process and owner-side checks."""
import hashlib
import inspect
import json
from pathlib import Path
import secrets
import tempfile
from urllib.error import HTTPError
from urllib.request import Request

from acceptance import HTTP, Node, until
from v2_botflow_e2e import ctl, write_executable

PATH = "/v3/delivery"
ID = "release"
BOT = "builder"
PEER = "reviewer"
STEP = "build"
ARTIFACT = "verified example v1"


def worker():
    """This function runs in the spawned process, with only its scoped credential."""
    import json
    import os
    import time
    from pathlib import Path
    from urllib.error import HTTPError
    from urllib.request import ProxyHandler, Request, build_opener

    assert "TARLA_PAIR_TEST" not in os.environ
    http = build_opener(ProxyHandler({}))
    run = os.environ["TARLA_RUN_ID"]
    with Path("launches").open("a") as log:
        print(run, file=log)
    headers = {
        "Authorization": "Bearer " + os.environ["TARLA_TOKEN"],
        "X-Tarla-Workspace": os.environ["TARLA_WORKSPACE"],
        "X-Tarla-Ctl-Role": "worker",
        "Content-Type": "application/json",
    }
    bot = os.environ["TARLA_BOT_ID"]
    job = json.loads(Path(f"job-{bot}.json").read_text())

    def call(action, *, attempt="", **args):
        body = dict(id=job["id"], action=action, **args)
        if action != "get":
            body.setdefault("requirement", job["requirement"])
            body["op_id"] = f"{action}-{run}{attempt}"
        request = Request(os.environ["TARLA_URL"] + "/v3/delivery",
                          data=json.dumps(body).encode(), headers=headers)
        with http.open(request, timeout=5) as response:
            return json.load(response)

    def denied(status, action, **args):
        try:
            call(action, attempt="-denied", **args)
        except HTTPError as error:
            assert error.code == status, (action, error.code)
        else:
            raise AssertionError(f"worker {action} unexpectedly succeeded")

    assert call("get")["requirement"] == job["requirement"]
    denied(403, "cancel")

    step = job["step"]
    if job.get("blocked"):
        denied(409, "claim", step=job["blocked"])

    # Both processes must reach the barrier before either claims. The winner
    # keeps its claim until the other worker has actually observed a conflict.
    def wait_for(marker):
        deadline = time.monotonic() + 8
        while not Path(marker).exists():
            if time.monotonic() > deadline:
                raise AssertionError(f"{bot} timed out waiting for {marker}")
            time.sleep(0.01)

    peer = job.get("race")
    if peer:
        Path(f"ready-{bot}").touch()
        wait_for(f"ready-{peer}")
    try:
        claimed = call("claim", step=step)
    except HTTPError as error:
        if not peer or error.code != 409:
            raise
        Path("contended").touch()
        wait_for("submitted")
        denied(409, "claim", step=step)
        # A lexical prefix without a path separator does not overlap.
        step = "independent"
        claimed = call("claim", attempt="-other", step=step)
    else:
        if peer:
            wait_for("contended")
    epoch = next(x["epoch"] for x in claimed["steps"] if x["id"] == step)
    data = dict(step=step, epoch=epoch, artifact=job["artifact"])
    if job.get("handoff"):
        call("fact", text="Review needed")
        assert call("fact", text="Review needed")["replayed"] is True
        review = dict(id="audit", objective="Review", scope="@read")
        denied(400, "propose", proposal=dict(review, scope="src"))
        call("propose", proposal=review)
        call("release", step=step, epoch=epoch, evidence="Hand off to reviewer")
        denied(409, "submit", **data)
        assert next(x["status"] for x in call("get")["steps"] if x["id"] == step) == "returning"
        print("worker released", step)
        return
    if job["requirement"] > 1:
        denied(409, "submit", requirement=job["requirement"] - 1, **data)
    board = call("submit", **data)
    if peer and step != "independent":
        Path("submitted").touch()
    assert call("submit", **data)["replayed"] is True
    submitted = next(x for x in board["steps"] if x["id"] == step)
    denied(403, "check", step=step, epoch=epoch, submit_rev=submitted["submit_rev"],
           sha256=submitted["sha256"], ok=True, exit_code=0, evidence="self approval")
    print("worker submitted", step)


def post(node, payload, *, token=None, workspace=None, reject=None):
    request = Request(node.url + PATH, data=json.dumps(payload).encode(), headers={
        "Authorization": "Bearer " + (node.token if token is None else token),
        "X-Tarla-Workspace": node.workspace if workspace is None else workspace,
        "Content-Type": "application/json",
    })
    try:
        with HTTP.open(request, timeout=8) as response:
            result = json.load(response)
    except HTTPError as error:
        assert error.code == reject, (
            payload["action"], error.code, error.read(240).decode(errors="replace"))
        return
    assert reject is None, f"{payload['action']} unexpectedly succeeded"
    return result


def run(root):
    node = Node(root / "home", "chief", "supervisor_and_executor")
    repo = root / "worktree"
    repo.mkdir()
    exe = root / "worker"
    write_executable(exe, inspect.getsource(worker) + "\nworker()\n")
    (node.dir / "botflow.yml").write_text(f"""version: "0.2"
workspace: {node.workspace}
nodes:
  chief:
    role: supervisor_and_executor
    herdr_cores:
      local:
        session: v3-acceptance
    templates:
      check:
        core: local
        command: "{exe}"
        workdir: "{repo}"
      review:
        core: local
        command: "{exe}"
        workdir: "{repo}"
bots:
  - id: {BOT}
    name: "Builder"
    targets: ["chief/check"]
  - id: {PEER}
    name: "Reviewer"
    targets: ["chief/review"]
""")
    secret = secrets.token_hex(32)
    get = dict(id=ID, action="get")
    create = dict(id=ID, action="create", op_id="create-1", goal="Prepare one output",
                  acceptance="All checks pass", mode="open", members=[BOT],
                  steps=[dict(id=STEP, objective="Build", scope="@read", after=[])])
    calls = []

    def start(number, requirement=1, *, delivery=ID, step=STEP, bot=BOT, **options):
        (repo / f"job-{bot}.json").write_text(json.dumps(dict(
            id=delivery, requirement=requirement, artifact=ARTIFACT, step=step, **options)))
        request = dict(id=delivery, action="launch", op_id=f"launch-{number}",
                       requirement=requirement, bot=bot)
        run_id = post(node, request)["run_id"]
        calls.append(run_id)
        replay = post(node, request)
        assert replay["run_id"] == run_id and replay["replayed"] is True
        return run_id

    def finish(run_id):
        def finished():
            row = node.api(f"/v1/runs/{run_id}")
            if row["observed_state"] in ("accepted", "executing"):
                return False
            assert row["observed_state"] == "succeeded", (
                row["observed_state"], str(row.get("receipt_summary", ""))[:500])
            return True

        until(finished, f"worker run {run_id}")

    def check_request(board, step):
        assert sorted((repo / "launches").read_text().splitlines()) == sorted(calls)
        submitted = next(x for x in board["steps"] if x["id"] == step)
        assert submitted["sha256"] == hashlib.sha256(ARTIFACT.encode()).hexdigest()
        return dict(id=board["id"], action="check", step=step, op_id=f"check-{step}-{len(calls)}",
                    requirement=board["requirement"], epoch=submitted["epoch"],
                    submit_rev=submitted["submit_rev"], sha256=submitted["sha256"],
                    ok=True, exit_code=0, evidence="independent assertion passed")

    def launch(number, requirement=1, *, delivery=ID, step=STEP, **options):
        finish(start(number, requirement, delivery=delivery, step=step, **options))
        return check_request(post(node, dict(get, id=delivery)), step)

    try:
        node.start(secret)
        post(node, create, token="wrong", reject=401)
        post(node, create, workspace="other", reject=409)
        single = dict(create, mode="single")
        assert post(node, single)["requirement"] == 1
        assert post(node, single)["replayed"] is True
        post(node, dict(single, goal="Unexpected mutation"), reject=409)
        stale = launch(1)
        post(node, dict(stale, op_id="wrong-hash", sha256="0" * 64), reject=409)
        revised = post(node, dict(id=ID, action="edit", op_id="edit-2", requirement=1,
                                  goal="Prepare revised output", acceptance="Run checks again"))
        assert revised["requirement"] == 2
        post(node, stale, reject=409)
        failed = launch(2, requirement=2)
        assert failed["sha256"] == stale["sha256"]
        assert post(node, dict(failed, exit_code=7))["steps"][0]["status"] == "rework"
        current = launch(3, requirement=2)
        assert current["sha256"] == failed["sha256"]
        assert current["submit_rev"] != failed["submit_rev"]
        post(node, dict(current, submit_rev=failed["submit_rev"], op_id="late"), reject=409)

        node.stop()
        node.start(secret)
        assert post(node, current)["status"] == "accepted"
        assert post(node, current)["replayed"] is True
        cancel = dict(id=ID, action="cancel", op_id="cancel", requirement=2)
        post(node, cancel, reject=409)
        request_file = root / "get.json"
        request_file.write_text(json.dumps(get))
        assert ctl(node, "delivery", "--input", str(request_file))["status"] == "accepted"
        assert (repo / "launches").read_text().splitlines() == calls

        other = dict(create, id="stop", op_id="create-stop")
        post(node, other)
        assert post(node, dict(cancel, id="stop", requirement=1))["status"] == "canceled"
        post(node, dict(id="stop", action="launch", op_id="late-launch",
                        requirement=1, bot=BOT), reject=409)

        follow = dict(id="verify", objective="Verify", scope="@read", after=[STEP])
        post(node, dict(create, id="chain", op_id="create-chain", members=[BOT, PEER],
                        steps=[dict(create["steps"][0], scope="src"), follow]))
        original = start("handoff", delivery="chain", handoff=True)
        finish(original)
        chain = post(node, dict(get, id="chain"))
        assert chain["steps"][0]["status"] == "rework"
        assert chain["facts"] == [dict(bot=BOT, run_id=original, text="Review needed")]
        assert [(s["id"], s["scope"]) for s in chain["steps"][2:]] == [("audit", "@read")]
        first = launch(4, delivery="chain", bot=PEER, blocked="verify")
        assert post(node, first)["status"] != "accepted"
        assert post(node, launch(5, delivery="chain", step="verify"))["status"] != "accepted"
        last = launch("audit", delivery="chain", step="audit", bot=PEER)
        assert post(node, last)["status"] == "accepted"

        paths = {"tree": "src", "file": "src/lib.rs", "independent": "src2/lib.rs"}
        post(node, dict(create, id="race", op_id="create-race", members=[BOT, PEER],
                        steps=[dict(id=s, objective=s, scope=p, after=[])
                               for s, p in paths.items()]))
        workers = {"tree": BOT, "file": PEER}
        left = start(6, delivery="race", step="tree", bot=BOT, race=PEER)
        right = start(7, delivery="race", step="file", bot=PEER, race=BOT)
        finish(left)
        finish(right)
        raced = post(node, dict(get, id="race"))
        submitted = {s["id"] for s in raced["steps"] if s.get("sha256")}
        assert "independent" in submitted and len(submitted) == 2, submitted
        winner, = submitted - {"independent"}
        loser, = workers.keys() - submitted
        post(node, check_request(raced, winner))
        released = launch(8, delivery="race", step=loser, bot=workers[loser])
        post(node, released)
        assert post(node, check_request(raced, "independent"))["status"] == "accepted"

        post(node, dict(create, id="bad-single", mode="single", members=[BOT, PEER]), reject=400)
        post(node, dict(create, id="budget", op_id="create-budget", mode="single", max_launches=1,
                        steps=[*create["steps"], follow]))
        post(node, dict(id="budget", action="launch", op_id="non-member",
                        requirement=1, bot=PEER), reject=403)
        first = launch(9, delivery="budget")
        assert post(node, first)["status"] != "accepted"
        post(node, dict(id="budget", action="launch", op_id="over-budget",
                        requirement=1, bot=BOT), reject=409)

        # No dependency edges. Only ordering or the explicit assignment blocks verify.
        post(node, dict(create, id="bad-assigned", mode="assigned"), reject=400)
        for mode in ("ordered", "assigned"):
            steps = [*create["steps"], dict(follow, after=[])]
            if mode == "assigned":
                steps = [dict(s, assignee=b) for s, b in zip(steps, (BOT, PEER))]
            post(node, dict(create, id=mode, mode=mode, members=[BOT, PEER], steps=steps))
            first = launch(f"{mode}-first", delivery=mode, blocked="verify")
            assert post(node, first)["status"] != "accepted"
            last = launch(f"{mode}-last", delivery=mode, step="verify", bot=PEER)
            assert post(node, last)["status"] == "accepted"
        assert sorted((repo / "launches").read_text().splitlines()) == sorted(calls)
    finally:
        node.stop()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions must be enabled")
    with tempfile.TemporaryDirectory(prefix="tarla-v3-delivery-") as path:
        run(Path(path))
    print("PASS V3 delivery: scoped workers, replay, revisions, independent checks, "
          "restart, cancellation, four modes, handoff, path contention and launch budget")
