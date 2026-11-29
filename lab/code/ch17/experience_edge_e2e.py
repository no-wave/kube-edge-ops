"""17장 경험 규칙집 엣지 출고·되돌림 실측 — site-a 의 llama.cpp SLM(16장 edge-slm)에 규칙집을 OCI 로 받아 싣는다.

단계(EXP 로 고른다, 기본 good,bad,rollback)
  good      e1(게이트 통과·병합·서명) 을 받아 과제 60건(SEED 7, 16장과 같은 과제)을 memory+rules 로 푼다
  bad       해로운 e1-bad 를 받아 앞 20건을 memory+rules 로 푼다. 엣지 L0 통과율이 good 의 같은 20건보다 0.1 넘게 낮으면 되돌림
  rollback  e1 로 되돌린다(엣지 캐시에 있어 서명 재검증·받기를 건너뛴다) → 같은 20건을 다시 푼다
엣지 판정은 정답을 보지 않는 L0 통과율만 쓴다(정답 대조 correct 는 측정용)
전제: 터널, edge-slm Running, lab/results/ch16/snapshot_m16-s0.json, lab/results/ch17/release_<ver>.json
  lab/.venv/bin/python -u lab/code/ch17/experience_edge_e2e.py <client_digest>
결과: lab/results/ch17/experience_edge_e2e.json
"""
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch11"))
import al_select_e2e as ase  # noqa: E402

OUT = ROOT / "results" / "ch17" / "experience_edge_e2e.json"
CLIENT = "registry.cl-al-ops.local/apps/slm-client:0.2.0@{}"
AGENT = "registry.cl-al-ops.local/apps/model-agent:0.3.0@sha256:da160b83c9ff838a2a9b4b8805d2c5f1f04e8291d1662193b0ec216519997460"
# 메모리 스냅샷과 규칙집을 받는다. 같은 다이제스트를 이미 검증해 받아 두었으면(.ok 표시) cosign·받기를 건너뛴다
FETCH = """set -e
fetch() {  # $1 저장소, $2 다이제스트, $3 받을 곳, $4 파일
  D=/var/lib/cl-al-ops/$3/${2#sha256:}
  t0=$(date +%s%N)
  if [ -f "$D/.ok" ] && [ -f "$D/$4" ]; then hit=true; else
    hit=false
    cosign verify --key /etc/cl-al-ops/cosign.pub --insecure-ignore-tlog=true --allow-http-registry "127.0.0.1:5000/$1@$2" >/dev/null
    mkdir -p "$D" && oras pull --plain-http -o "$D" "127.0.0.1:5000/$1@$2" >/dev/null && touch "$D/.ok"
  fi
  ln -sfn "$D" /var/lib/cl-al-ops/$3/current
  t1=$(date +%s%N)
  echo "FETCH {\\"repo\\": \\"$1\\", \\"cache_hit\\": $hit, \\"ms\\": $(( (t1-t0)/1000000 )), \\"bytes\\": $(du -b "$D/$4" | cut -f1)}"
}
fetch memory/fewshot "$MEM_DIGEST" memory memory.json
fetch memory/experience "$EXP_DIGEST" experience experience.json
"""


def client(name: str, exp_digest: str, mem_digest: str, client_digest: str, n: int) -> dict:
    vols = [{"name": "state", "mountPath": "/var/lib/cl-al-ops/memory", "subPath": "memory"}]
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "edge", "labels": {"app": "slm-client"}},
           "spec": {"hostNetwork": True, "dnsPolicy": "Default", "restartPolicy": "Never", "nodeSelector": {"cl-al-ops/site": "site-a"},
                    "tolerations": [{"key": "node-role.kubernetes.io/edge", "operator": "Exists", "effect": "NoSchedule"}],
                    "initContainers": [{"name": "fetch", "image": AGENT, "command": ["sh", "-c", FETCH],
                                        "env": [{"name": "MEM_DIGEST", "value": mem_digest}, {"name": "EXP_DIGEST", "value": exp_digest}],
                                        "volumeMounts": [{"name": "mem", "mountPath": "/var/lib/cl-al-ops/memory"},
                                                         {"name": "exp", "mountPath": "/var/lib/cl-al-ops/experience"},
                                                         {"name": "pub", "mountPath": "/etc/cl-al-ops", "readOnly": True}]}],
                    "containers": [{"name": "client", "image": CLIENT.format(client_digest),
                                    "env": [{"name": "N", "value": str(n)}, {"name": "SEED", "value": "7"}, {"name": "K", "value": "3"},
                                            {"name": "CONDS", "value": "memory+rules"}],
                                    "volumeMounts": [{"name": "mem", "mountPath": "/var/lib/cl-al-ops/memory", "readOnly": True},
                                                     {"name": "exp", "mountPath": "/var/lib/cl-al-ops/experience", "readOnly": True}]}],
                    "volumes": [{"name": "mem", "hostPath": {"path": "/var/lib/cl-al-ops/memory", "type": "DirectoryOrCreate"}},
                                {"name": "exp", "hostPath": {"path": "/var/lib/cl-al-ops/experience", "type": "DirectoryOrCreate"}},
                                {"name": "pub", "configMap": {"name": "slm-cosign-pub"}}]}}
    del vols
    ase.kubectl("-n", "edge", "delete", "pod", name, "--ignore-not-found", "--wait=true")
    t0 = time.time()
    ase.kubectl("apply", "-f", "-", inp=json.dumps(pod))
    ase.wait_done([name], 7200)
    text = ase.kubectl("-n", "edge", "logs", name, "-c", "client")
    st = json.loads(ase.kubectl("-n", "edge", "get", "pod", name, "-o", "json"))["status"]
    started = next((c["state"].get("running", c["state"].get("terminated", {})).get("startedAt") for c in st.get("containerStatuses", [])), None)
    r = ase.tagged(text, "RESULT")[-1]
    r["fetch"] = ase.tagged(ase.kubectl("-n", "edge", "logs", name, "-c", "fetch"), "FETCH")
    r["wall_s"] = round(time.time() - t0, 1)
    r["client_started_at"] = started
    r["tasks"] = ase.tagged(text, "TASK")
    return r


def l0_rate(rows: list[dict], ids: set[str]) -> float:
    rs = [x for x in rows if x["id"] in ids]
    return round(sum(x["l0"] == "pass" for x in rs) / len(rs), 4)


def acc(rows: list[dict], ids: set[str]) -> float:
    rs = [x for x in rows if x["id"] in ids]
    return round(sum(x["correct"] for x in rs) / len(rs), 4)


def main() -> None:
    client_digest = sys.argv[1]
    exps = os.environ.get("EXP", "good,bad,rollback").split(",")
    mem = json.loads((ROOT / "results" / "ch16" / "snapshot_m16-s0.json").read_text())["digest"]
    rel = lambda v: json.loads((ROOT / "results" / "ch17" / f"release_{v}.json").read_text())["publish"]  # noqa: E731
    good, bad = rel("e1"), rel("e1-bad")
    res = json.loads(OUT.read_text()) if OUT.exists() else {}
    res["refs"] = {"memory": mem, "good": good["ref"], "bad": bad["ref"]}
    if "good" in exps:
        res["good"] = client("exp-good", good["digest"], mem, client_digest, 60)
        OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
        print("good", res["good"]["summary"], res["good"]["fetch"], flush=True)
    ids = {t["id"] for t in res["good"]["tasks"][:20]}
    if "bad" in exps:
        res["bad"] = client("exp-bad", bad["digest"], mem, client_digest, 20)
        g, b = l0_rate(res["good"]["tasks"], ids), l0_rate(res["bad"]["tasks"], ids)
        res["decision"] = {"l0_good_first20": g, "l0_bad": b, "rollback": b < g - 0.1}
        OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
        print("bad", res["bad"]["summary"], res["decision"], flush=True)
    if "rollback" in exps and res["decision"]["rollback"]:
        res["rollback"] = client("exp-rollback", good["digest"], mem, client_digest, 20)
        res["decision"]["l0_after_rollback"] = l0_rate(res["rollback"]["tasks"], ids)
        res["decision"]["acc"] = {k: acc(res[k]["tasks"], ids) for k in ("good", "bad", "rollback")}
        OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
        print("rollback", res["rollback"]["summary"], res["rollback"]["fetch"], res["decision"], flush=True)
    # 16장 같은 과제의 memory(규칙 없음) 결과와 나란히 둔다
    e16 = json.loads((ROOT / "results" / "ch16" / "edge_slm_e2e.json").read_text())
    if "client" in e16:
        mrows = [t for t in e16["client"]["tasks"] if t["cond"] == "memory"]
        res["compare_ch16_memory"] = {"acc": e16["client"]["summary"]["memory"]["acc"],
                                      "l0_pass": e16["client"]["summary"]["memory"]["l0_pass"],
                                      "first20": {"acc": acc(mrows, ids), "l0_pass": l0_rate(mrows, ids)}}
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
