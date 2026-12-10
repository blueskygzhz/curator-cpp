#!/usr/bin/env python3
"""Acceptance gate: a stage actor killed mid-file on the loop path is recovered, and the output stays exact.

Dev tool. It generates an 8-file input (each file takes ~14 s, so every actor is mid-file for most of the run),
computes the CLI reference, runs curator-ray-api --executor loop, SIGKILLs one live stage actor process about
13 s in, and requires: driver exit 0, at least one 'batch lost its actor' event, no 'no retries left' event,
and output byte-identical to the reference.
Usage: recovery_loop.py CURATOR_CPP RAY_API_BIN HOST:PORT
"""
import json, os, random, signal, subprocess, sys, tempfile, time, pathlib

def main():
    cli, rayapi, host = sys.argv[1], sys.argv[2], sys.argv[3]
    work = pathlib.Path(tempfile.mkdtemp(prefix="recovery-"))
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
    proc = subprocess.Popen([rayapi, "--executor", "loop", "--cluster-cpus", "32", "--ray-address", host,
                             "--input-dir", str(inp), "--output-dir", str(out_dir), "--pipeline", str(pipe),
                             "--files-per-partition", "1", "--stall-timeout-s", "120"],
                            stdout=log, stderr=subprocess.STDOUT, env=env)
    t0, seen, killed = time.time(), None, None
    while proc.poll() is None and time.time() - t0 < 900:
        if killed is None:
            alive = [a for a in list_actors(limit=500, detail=True)
                     if a.state == "ALIVE" and (a.name or "").startswith("Stage_00_") and a.pid]
            if alive:
                seen = seen or time.time()
                if time.time() - seen > 12:
                    os.kill(alive[0].pid, signal.SIGKILL)
                    killed = alive[0].name
        time.sleep(0.5)
    if proc.poll() is None:
        proc.kill(); print("FAIL: driver hung after the kill"); return 1
    log.close()
    text = log_path.read_text(errors="replace")
    lost = text.count("batch lost its actor")
    gave_up = text.count("no retries left")
    got = "".join(p.read_text() for p in sorted((out_dir).glob("part-*.jsonl"))) if out_dir.exists() else ""
    checks = {"killed a live actor": killed is not None, "driver exit 0": proc.returncode == 0,
              "lost-actor events > 0": lost > 0, "no call exhausted retries": gave_up == 0,
              "output identical to CLI": got == ref}
    for name, ok in checks.items():
        print(("PASS" if ok else "FAIL"), name)
    print(f"killed={killed} lost_events={lost} gave_up={gave_up}")
    return 0 if all(checks.values()) else 1

if __name__ == "__main__":
    sys.exit(main())
