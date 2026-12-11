#!/usr/bin/env python3
"""Acceptance gate: a stage actor killed mid-file on the loop path, under one actor-death policy.

Dev tool. It generates an 8-file input (each file takes ~14 s, so every actor is mid-file for most of the run),
computes the CLI reference, runs curator-ray-api (default executor, loop) with the given --actor-death policy,
SIGKILLs one live stage actor process about 13 s in, and checks the driver.

  fail  (default, upstream): the driver exits non-zero, does not hang, names the stage and the actor in the
        error ("Stage 00 - ScoreFilter: actor <id> died during process_data (RayActorError)"), writes no output,
        and does not resubmit the call.
  retry (non-upstream, --actor-death retry): the driver exits 0, prints "non-upstream: retry on actor death",
        reports at least one lost-actor event, and its output is byte-identical to the CLI reference.

Usage: recovery_loop.py CURATOR_CPP RAY_API_BIN HOST:PORT [--actor-death fail|retry]
Exit status: 0 when every check of the chosen policy passes, 1 otherwise.
"""
import json, os, random, signal, subprocess, sys, tempfile, time, pathlib

STAGE_POOL = "Stage 00 - ScoreFilter"
DEATH_TEXT = "died during process_data (RayActorError)"
NON_UPSTREAM_TEXT = "non-upstream: retry on actor death"


def parse_args(argv):
    policy = "fail"
    if "--actor-death" in argv:
        i = argv.index("--actor-death")
        policy = argv[i + 1] if i + 1 < len(argv) else ""
        argv = argv[:i] + argv[i + 2:]
    if policy not in ("fail", "retry") or len(argv) != 3:
        raise SystemExit("usage: recovery_loop.py CURATOR_CPP RAY_API_BIN HOST:PORT [--actor-death fail|retry]")
    return argv[0], argv[1], argv[2], policy


def main():
    cli, rayapi, host, policy = parse_args(sys.argv[1:])
    work = pathlib.Path(tempfile.mkdtemp(prefix="actor-death-"))
    inp = work / "in"; inp.mkdir()
    rnd = random.Random(11)
    words = "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu".split()
    for f in range(8):
        with open(inp / f"part-{f:02d}.jsonl", "w", encoding="utf-8") as out:
            for i in range(150000):
                text = " ".join(rnd.choice(words) for _ in range(rnd.randint(1, 10)))
                out.write(json.dumps({"id": f"{f}-{i}", "text": text}, ensure_ascii=False) + "\n")
    pipe = work / "pipe.json"
    pipe.write_text(json.dumps({"stages": [{"name": "wc", "class": "ScoreFilter", "config": {"filters": [
        {"filter": "word-count", "min": 2, "score_field": "wc"}], "num_workers": 4}}],
        "output": {"fields": ["id", "text", "wc"]}}))
    files = sorted(str(p) for p in inp.glob("*.jsonl"))
    ref = subprocess.run([cli, "score-filter", "--filter", "word-count", "--min", "2", "--score-field", "wc",
                          "--output-field", "id", "--output-field", "text", "--output-field", "wc"]
                         + sum([["--input", f] for f in files], []), capture_output=True, text=True, check=True).stdout
    # Ray reads its auth settings from this process's environment, so set them here and pass them on.
    os.environ["RAY_AUTH_MODE"] = "token"
    os.environ["RAY_AUTH_TOKEN"] = pathlib.Path.home().joinpath(".ray/auth_token").read_text().strip()
    env = dict(os.environ)
    import ray
    from ray.util.state import list_actors
    ray.init(address=host, ignore_reinit_error=True, logging_level="ERROR")
    out_dir, log_path = work / "out", work / "driver.log"
    log = open(log_path, "w")
    # No --executor flag: the gate runs the default executor (loop). The CPU count comes from the dashboard, as in
    # the other cluster gates (the single-node head binds the dashboard to 127.0.0.1, hence CURATOR_DASHBOARD).
    dashboard = os.environ.get("CURATOR_DASHBOARD", "http://127.0.0.1:8265")
    proc = subprocess.Popen([rayapi, "--actor-death", policy, "--dashboard", dashboard, "--ray-address", host,
                             "--input-dir", str(inp), "--output-dir", str(out_dir), "--pipeline", str(pipe),
                             "--files-per-partition", "1", "--stall-timeout-s", "120"],
                            stdout=log, stderr=subprocess.STDOUT, env=env)
    t0, seen, killed, killed_pid, killed_while_running = time.time(), None, None, None, False
    while proc.poll() is None and time.time() - t0 < 900:
        if killed is None:
            alive = [a for a in list_actors(limit=500, detail=True)
                     if a.state == "ALIVE" and (a.name or "").startswith("Stage_00_") and a.pid]
            if alive:
                seen = seen or time.time()
                if time.time() - seen > 12:
                    killed_pid = alive[0].pid
                    # Record whether the driver was still running at the kill: a kill after the driver
                    # already exited proves nothing about the fail policy.
                    killed_while_running = proc.poll() is None
                    os.kill(killed_pid, signal.SIGKILL)
                    killed = alive[0].name
        time.sleep(0.5)
    hung = proc.poll() is None
    if hung:
        proc.kill()
    proc.wait()
    log.close()
    text = log_path.read_text(errors="replace")
    lost = text.count("batch lost its actor")
    gave_up = text.count("no retries left")
    resubmitted = text.count("resubmitting")
    got = "".join(p.read_text() for p in sorted((out_dir).glob("part-*.jsonl"))) if out_dir.exists() else ""
    if policy == "fail":
        checks = {
            "killed a live actor": killed is not None,
            "killed while driver running": killed_while_running,
            "driver did not hang": not hung,
            "driver exit non-zero": proc.returncode != 0 and not hung,
            "error names stage and actor": f"{STAGE_POOL}: actor " in text and DEATH_TEXT in text,
            "no call resubmitted": resubmitted == 0 and lost == 0,
            "no output written": got == "",
        }
    else:
        checks = {
            "killed a live actor": killed is not None,
            "driver did not hang": not hung,
            "driver exit 0": proc.returncode == 0,
            "non-upstream line printed": NON_UPSTREAM_TEXT in text,
            "lost-actor events > 0": lost > 0,
            "no call exhausted retries": gave_up == 0,
            "output identical to CLI": got == ref,
        }
    for name, ok in checks.items():
        print(("PASS" if ok else "FAIL"), name)
    # A run is only evidence when the kill landed while the driver was still working. Otherwise the kill proved
    # nothing about the policy, and the gate must retry rather than count it as a pass or a fail.
    print(f"invalid_run={0 if killed_while_running else 1}")
    print(f"policy={policy} killed={killed} pid={killed_pid} running_at_kill={killed_while_running} driver_exit={proc.returncode} hung={hung} "
          f"lost_events={lost} resubmitted={resubmitted} gave_up={gave_up}")
    for line in text.splitlines():
        if STAGE_POOL in line or NON_UPSTREAM_TEXT in line or "curator-ray-api:" in line:
            print("driver:", line)
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
