"""16장 엣지 SLM 운영 경로 실측 — site-a 에 llama.cpp SLM 을 올리고, 메모리 스냅샷을 받아 엣지에서 풀이·L0 를 돈다.

1. edge-slm: GGUF(2.78GB)를 엣지 Zot 미러로 받아(cosign 확인) llama-server 를 띄운다. 첫 받기·Ready 시간
2. slm-client 파드: 메모리 스냅샷(memory/fewshot, OCI·서명)을 받아 과제 N 건을 none·memory 두 조건으로 푼다
전제: 터널, lab/results/ch16/snapshot_<tag>.json, 이미지 apps/llama-cpp:b12329·apps/slm-client:0.1.0
  lab/.venv/bin/python -u lab/code/ch16/edge_slm_e2e.py m16-s0
결과: lab/results/ch16/edge_slm_e2e.json
"""
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch11"))
import al_select_e2e as ase  # noqa: E402

OUT = ROOT / "results" / "ch16" / "edge_slm_e2e.json"
CLIENT = "registry.cl-al-ops.local/apps/slm-client:0.1.0@{}"
FETCH = """set -e
R=127.0.0.1:5000/memory/fewshot@${DIGEST}
D=/var/lib/cl-al-ops/memory/${DIGEST#sha256:}
t0=$(date +%s%N)
cosign verify --key /etc/cl-al-ops/cosign.pub --insecure-ignore-tlog=true --allow-http-registry "$R" >/dev/null
t1=$(date +%s%N)
mkdir -p "$D" && oras pull --plain-http -o "$D" "$R" >/dev/null && ln -sfn "$D" /var/lib/cl-al-ops/memory/current
t2=$(date +%s%N)
echo "FETCH {\\"verify_ms\\": $(( (t1-t0)/1000000 )), \\"pull_ms\\": $(( (t2-t1)/1000000 )), \\"bytes\\": $(du -b "$D"/memory.json | cut -f1)}"
"""


def main() -> None:
    tag, client_digest = sys.argv[1], sys.argv[2]
    snap = json.loads((ROOT / "results" / "ch16" / f"snapshot_{tag}.json").read_text())
    res = json.loads(OUT.read_text()) if OUT.exists() else {}
    pub = ase.kubectl("-n", "edge", "create", "configmap", "slm-cosign-pub", f"--from-file={ROOT / 'infra/edge/k8s/vision/cosign.pub'}",
                      "--dry-run=client", "-o", "json")
    ase.kubectl("apply", "-f", "-", inp=pub)
    if "slm" not in res:
        t0 = time.time()
        ase.kubectl("apply", "-f", str(ROOT / "infra" / "edge" / "k8s" / "slm" / "edge-slm.yaml"))
        ase.kubectl("-n", "edge", "rollout", "status", "deploy/edge-slm", "--timeout=1800s")
        ready = time.time() - t0
        pod = ase.kubectl("-n", "edge", "get", "pods", "-l", "app=edge-slm", "-o", "jsonpath={.items[0].metadata.name}")
        fetch = ase.tagged(ase.kubectl("-n", "edge", "logs", pod, "-c", "fetch"), "FETCH")
        res["slm"] = {"ready_s": round(ready, 1), "fetch": fetch[-1] if fetch else None, "pod": pod}
        OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
        print("slm", res["slm"], flush=True)
    name = f"slm-client-{tag}"
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "edge", "labels": {"app": "slm-client"}},
           "spec": {"hostNetwork": True, "dnsPolicy": "Default", "restartPolicy": "Never", "nodeSelector": {"cl-al-ops/site": "site-a"},
                    "tolerations": [{"key": "node-role.kubernetes.io/edge", "operator": "Exists", "effect": "NoSchedule"}],
                    "initContainers": [{"name": "fetch", "image": "registry.cl-al-ops.local/apps/model-agent:0.3.0@sha256:da160b83c9ff838a2a9b4b8805d2c5f1f04e8291d1662193b0ec216519997460",
                                        "command": ["sh", "-c", FETCH], "env": [{"name": "DIGEST", "value": snap["digest"]}],
                                        "volumeMounts": [{"name": "mem", "mountPath": "/var/lib/cl-al-ops/memory"},
                                                         {"name": "pub", "mountPath": "/etc/cl-al-ops", "readOnly": True}]}],
                    "containers": [{"name": "client", "image": CLIENT.format(client_digest),
                                    "env": [{"name": "N", "value": "60"}, {"name": "SEED", "value": "7"}, {"name": "K", "value": "3"}],
                                    "volumeMounts": [{"name": "mem", "mountPath": "/var/lib/cl-al-ops/memory", "readOnly": True}]}],
                    "volumes": [{"name": "mem", "hostPath": {"path": "/var/lib/cl-al-ops/memory", "type": "DirectoryOrCreate"}},
                                {"name": "pub", "configMap": {"name": "slm-cosign-pub"}}]}}
    ase.kubectl("-n", "edge", "delete", "pod", name, "--ignore-not-found", "--wait=true")
    t0 = time.time()
    ase.kubectl("apply", "-f", "-", inp=json.dumps(pod))
    ase.wait_done([name], 7200)
    text = ase.kubectl("-n", "edge", "logs", name, "-c", "client")
    r = ase.tagged(text, "RESULT")[-1]
    r["fetch"] = (ase.tagged(ase.kubectl("-n", "edge", "logs", name, "-c", "fetch"), "FETCH") or [None])[-1]
    r["wall_s"] = round(time.time() - t0, 1)
    r["tasks"] = ase.tagged(text, "TASK")
    r["snapshot_ref"] = snap["ref"]
    res["client"] = r
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
    print(json.dumps({k: v for k, v in r.items() if k != "tasks"}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
