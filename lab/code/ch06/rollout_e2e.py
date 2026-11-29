"""6장 출고 경로 실측 — 학습·등록·서명 → GitOps 커밋 → Argo CD 동기화 → 엣지 미러 → 엣지 에이전트 ACTIVE.

Mac 에서 lab/.venv 로 실행한다. 터널·Argo CD·엣지 Zot·model-agent 가 떠 있어야 한다(CLAUDE.md 6장).
  1. 정상 출고 TRIALS 번: 새 버전을 서명해 올리고 두 사이트를 한 커밋으로 바꾼다
  2. 서명 없는 버전: site-a 만 바꾼다 → 새 파드는 REJECT, 옛 버전은 계속 ACTIVE 인지 본다 → 되돌리는 커밋으로 회복
  3. 단절 중 재시작: site-a 망을 끊고 에이전트 컨테이너를 죽인다 → 엣지 캐시(이미지·아티팩트·서명)만으로 다시 ACTIVE 되는지
시각은 Mac 시계로 맞춘다(엣지·서버 시계 차는 bus_e2e.clock_offset 으로 잰다). Argo 의 finishedAt 은 초 단위다.
결과: lab/results/ch06/rollout_e2e.json
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "ch05"))
import fleet  # noqa: E402
from bus_e2e import clock_offset  # noqa: E402

ROOT = HERE.parents[1]
OUT = ROOT / "results" / "ch06" / "rollout_e2e.json"
ENV = fleet.ENV
PY = str(ROOT / ".venv" / "bin" / "python")
EDGE_NODE = ROOT / "infra" / "edge" / "edge-node.sh"
SITES = ("site-a", "site-b")
TRIALS = int(os.environ.get("TRIALS", "3"))
BASE_VERSION = int(os.environ.get("BASE_VERSION", "10"))


def kubectl(*args: str, check: bool = True) -> str:
    return subprocess.run(["kubectl", *args], env=ENV, capture_output=True, text=True, check=check).stdout


def publish(version: str, unsigned: bool = False) -> dict:
    args = [PY, str(HERE / "publish_model.py"), "--version", version] + (["--unsigned"] if unsigned else [])
    out = subprocess.run(args, capture_output=True, text=True, check=True).stdout
    return json.loads(next(l for l in out.splitlines() if l.startswith("PUBLISH "))[8:])


def set_models(refs: dict) -> dict:
    import re
    for site, ref in refs.items():
        k = fleet.FLEET / "apps" / "edge-model" / "overlays" / site / "kustomization.yaml"
        k.write_text(re.sub(r"MODEL_REF=\S+", f"MODEL_REF={ref}", k.read_text()))
    return fleet.sync(", ".join(f"{s}: 모델 {r}" for s, r in refs.items()))


def agent_events(site: str) -> list[dict]:
    pods = kubectl("-n", "edge", "get", "pods", "-l", f"app=model-agent,cl-al-ops/site={site}",
                   "-o", "jsonpath={.items[*].metadata.name}").split()
    ev = []
    for p in pods:
        for line in kubectl("-n", "edge", "logs", p, check=False).splitlines():
            for kind in ("ACTIVE", "REJECT"):
                if line.startswith(kind + " "):
                    ev.append({"kind": kind, "pod": p, **json.loads(line[len(kind) + 1:])})
    return ev


def argo(site: str) -> dict:
    app = json.loads(kubectl("-n", "control", "get", "application", f"edge-model-{site}", "-o", "json"))
    st = app.get("status", {})
    op = st.get("operationState", {})
    return {"revision": st.get("sync", {}).get("revision"), "sync": st.get("sync", {}).get("status"),
            "health": st.get("health", {}).get("status"), "op_phase": op.get("phase"),
            "op_revision": op.get("syncResult", {}).get("revision"), "op_finished": op.get("finishedAt")}


def iso_ns(s: str) -> int:
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1e9)


def wait_rollout(commit: str, targets: dict, off: dict, pushed_ns: int, timeout: float = 300) -> dict:
    """targets: site -> digest. 사이트마다 Argo 동기화 완료·엣지 ACTIVE·Argo Healthy 시각(push 기준 초)을 잰다."""
    res = {s: {} for s in targets}
    t_end = time.time() + timeout
    while time.time() < t_end and not all("healthy_s" in r for r in res.values()):
        for s, dig in targets.items():
            r = res[s]
            a = argo(s)
            if "synced_s" not in r and a["op_revision"] == commit and a["op_phase"] == "Succeeded" and a["op_finished"]:
                r["synced_s"] = round((iso_ns(a["op_finished"]) - off["server"] - pushed_ns) / 1e9, 1)
            if "active_s" not in r:
                act = [e for e in agent_events(s) if e["kind"] == "ACTIVE" and e["digest"] == dig
                       and e["t_ns"] - off[s] > pushed_ns]
                if act:
                    e = act[0]
                    r["active_s"] = round((e["t_ns"] - off[s] - pushed_ns) / 1e9, 2)
                    r["agent"] = {k: e.get(k) for k in ("cache_hit", "verify_mode", "bytes", "resolve_ms", "verify_ms", "pull_ms", "load_ms")}
            if "healthy_s" not in r and "active_s" in r and a["revision"] == commit and a["health"] == "Healthy":
                r["healthy_s"] = round((time.time_ns() - pushed_ns) / 1e9, 1)
        time.sleep(1)
    return res


def wait_rollback(site: str, commit: str, pushed_ns: int, timeout: float = 300) -> dict:
    """되돌리기: 옛 파드가 계속 돌고 있으므로 새 ACTIVE 는 없다. Argo 가 그 커밋으로 Healthy 이고 파드가 하나만 남는 때를 잰다."""
    t_end = time.time() + timeout
    while time.time() < t_end:
        a = argo(site)
        pods = kubectl("-n", "edge", "get", "pods", "-l", f"app=model-agent,cl-al-ops/site={site}",
                       "-o", "jsonpath={.items[*].metadata.name}").split()
        if a["revision"] == commit and a["health"] == "Healthy" and len(pods) == 1:
            return {"healthy_single_pod_s": round((time.time_ns() - pushed_ns) / 1e9, 1), "pod": pods[0]}
        time.sleep(1)
    return {"healthy_single_pod_s": None}


def edge_agent_log_tail(site: str) -> list[str]:
    """망이 끊긴 동안 쓰는 엣지 쪽 로그 읽기(kubelet 로그 파일)."""
    out = subprocess.run(["docker", "exec", f"kubeedge-{site}", "sh", "-c",
                          "cat /var/log/pods/edge_model-agent-*/agent/*.log 2>/dev/null"],
                         capture_output=True, text=True).stdout
    return out.splitlines()


def offline_restart(off: dict) -> dict:
    # 3. 단절 중 재시작: 컨테이너를 죽이면 edged 가 엣지에서 혼자 다시 띄운다
    cid = subprocess.run(["docker", "exec", "kubeedge-site-a", "sh", "-c",
                          "ctr -n k8s.io tasks ls | awk '$3==\"RUNNING\"{print $1}' | while read c; do "
                          "ctr -n k8s.io containers info $c | grep -q '\"io.kubernetes.container.name\": \"agent\"' && echo $c; done"],
                         capture_output=True, text=True).stdout.split()
    subprocess.run([str(EDGE_NODE), "cut", "site-a"], check=True, capture_output=True)
    time.sleep(5)
    t_kill = time.time_ns()
    for c in cid:
        subprocess.run(["docker", "exec", "kubeedge-site-a", "ctr", "-n", "k8s.io", "tasks", "kill", "-s", "SIGKILL", c],
                       capture_output=True)
    offline_active = None
    t_end = time.time() + 180
    while time.time() < t_end and offline_active is None:
        # kubelet 은 컨테이너 로그 파일을 최근 두 개만 남기므로 줄 수가 아니라 시각으로 새 ACTIVE 를 찾는다
        for raw in edge_agent_log_tail("site-a"):
            if "ACTIVE " in raw:
                a = json.loads(raw[raw.index("ACTIVE ") + 7:])
                if a["t_ns"] - off["site-a"] > t_kill:
                    offline_active = a
        time.sleep(1)
    t_found = time.time()
    # 단절을 유지한 채 30초 더 지켜 재시작이 안정적인지(다시 죽지 않는지) 본다
    if offline_active:
        time.sleep(30)
    still = [l for l in edge_agent_log_tail("site-a") if "REJECT " in l or "Traceback" in l]
    subprocess.run([str(EDGE_NODE), "heal", "site-a"], check=True, capture_output=True)
    offline = {
        "killed_containers": len(cid), "outage": "site-a 망 단절 상태에서 kill",
        "active_after_kill_s": round((offline_active["t_ns"] - off["site-a"] - t_kill) / 1e9, 2) if offline_active else None,
        "errors_while_offline": len(still),
        "agent": {k: offline_active[k] for k in ("digest", "cache_hit", "verify_mode", "resolve_ms", "verify_ms", "pull_ms", "load_ms")} if offline_active else None,
    }
    print("offline", json.dumps(offline, ensure_ascii=False), flush=True)
    return offline



def main() -> None:
    loop = "while read l; do date +%s%N; done"
    clocks = {"server": clock_offset(["ssh", "h200", f"bash -c '{loop}'"])}
    for s in SITES:
        clocks[s] = clock_offset(["docker", "exec", "-i", f"kubeedge-{s}", "bash", "-c", loop])
    off = {k: int(v["offset_ms"] * 1e6) for k, v in clocks.items()}
    print("clocks", clocks, flush=True)
    if os.environ.get("ONLY") == "offline":
        res = offline_restart(off)
        (OUT.parent / "offline_restart_only.json").write_text(json.dumps(
            {"measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **res}, ensure_ascii=False, indent=2) + "\n")
        return

    # 1. 정상 출고
    trials = []
    for i in range(TRIALS):
        ver = str(BASE_VERSION + i)
        pub = publish(ver)
        refs = {s: f"models/sensor-ae:{ver}@{pub['digest']}" for s in SITES}
        git = set_models(refs)
        roll = wait_rollout(git["commit"], {s: pub["digest"] for s in SITES}, off, git["pushed_ns"])
        trials.append({"version": ver, "publish": pub, "commit": git["commit"],
                       "push_s": round((git["pushed_ns"] - git["push_start_ns"]) / 1e9, 2), "sites": roll})
        print("trial", json.dumps(trials[-1], ensure_ascii=False), flush=True)
        time.sleep(10)
    good = trials[-1]

    # 2. 서명 없는 버전 → 거부와 되돌리기
    bad_ver = f"{BASE_VERSION + TRIALS}-unsigned"
    bad = publish(bad_ver, unsigned=True)
    git_bad = set_models({"site-a": f"models/sensor-ae:{bad_ver}@{bad['digest']}"})
    t_end = time.time() + 120
    reject = None
    while time.time() < t_end and reject is None:
        rj = [e for e in agent_events("site-a") if e["kind"] == "REJECT" and e.get("digest") == bad["digest"]]
        reject = rj[0] if rj else None
        time.sleep(1)
    time.sleep(10)
    pods = json.loads(kubectl("-n", "edge", "get", "pods", "-l", "app=model-agent,cl-al-ops/site=site-a", "-o", "json"))["items"]
    still = [{"pod": p["metadata"]["name"],
              "ready": all(c.get("ready") for c in p["status"].get("containerStatuses", [])),
              "restarts": sum(c.get("restartCount", 0) for c in p["status"].get("containerStatuses", []))} for p in pods]
    current = subprocess.run(["docker", "exec", "kubeedge-site-a", "readlink", "/var/lib/cl-al-ops/models/current"],
                             capture_output=True, text=True).stdout.strip()
    argo_bad = argo("site-a")
    git_back = set_models({"site-a": f"models/sensor-ae:{good['version']}@{good['publish']['digest']}"})
    back = wait_rollback("site-a", git_back["commit"], git_back["pushed_ns"])
    pods_after = kubectl("-n", "edge", "get", "pods", "-l", "app=model-agent,cl-al-ops/site=site-a",
                         "-o", "jsonpath={.items[*].metadata.name}").split()
    unsigned = {
        "version": bad_ver, "digest": bad["digest"], "commit": git_bad["commit"],
        "reject": {k: reject[k] for k in ("stage", "pod")} | {"after_push_s": round((reject["t_ns"] - off["site-a"] - git_bad["pushed_ns"]) / 1e9, 2)} if reject else None,
        "pods_10s_after_reject": still, "current_symlink": current,
        "current_is_previous_good": current == good["publish"]["digest"].replace(":", "_"),
        "argo_while_rejected": {k: argo_bad[k] for k in ("sync", "health")},
        "rollback_commit": git_back["commit"], "rollback": back, "pods_after_rollback": pods_after,
    }
    print("unsigned", json.dumps(unsigned, ensure_ascii=False), flush=True)
    time.sleep(10)

    offline = offline_restart(off)

    result = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "path": "publish_model.py(Mac) → MLflow 3.18.0 → Zot v2.1.23(중앙) ← cosign v3.1.6 서명 → Gitea 커밋 → Argo CD v3.6.3(웹훅) → edge Zot 미러(sync onDemand) → model-agent(oras 1.4.0·cosign verify·onnxruntime)",
        "clock_offsets_vs_mac": clocks,
        "note": "_s 값은 Gitea push 완료 시각 기준 초다. synced_s 는 Argo finishedAt(초 단위)이라 ±1초 오차가 있다. healthy_s 는 Mac 에서 1초 주기로 본 값이다",
        "rollouts": trials, "unsigned": unsigned, "offline_restart": offline,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
