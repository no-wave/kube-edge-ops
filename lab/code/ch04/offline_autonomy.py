"""4장 오프라인 자율 확인 — 엣지 망을 끊었다가 복구하며 중앙·엣지 상태를 잰다.

1) site-a 의 Docker 네트워크를 끊는다
2) 중앙에서 노드 Ready 조건이 True 가 아니게 될 때까지 걸린 시간을 잰다
3) 끊긴 동안 엣지 컨테이너 안에서 파드 컨테이너가 계속 도는지, 로그가 계속 쌓이는지 본다
4) 망을 복구하고 중앙에서 다시 Ready 가 될 때까지 걸린 시간을 잰다
결과는 lab/results/ch04/offline_autonomy.json 에 쓴다.
"""
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EDGE = ROOT / "infra" / "edge" / "edge-node.sh"
OUT = ROOT / "results" / "ch04" / "offline_autonomy.json"
SITE = "site-a"
POD = "edge-smoke-site-a"
OFFLINE_HOLD_S = 90  # 끊긴 상태를 유지하는 시간
POLL_S = 2


def sh(cmd: str) -> str:
    return subprocess.run(cmd, shell=True, capture_output=True, text=True).stdout.strip()


def cloud_ready() -> str:
    """중앙 클러스터가 본 노드 Ready 조건 값(True/False/Unknown)."""
    remote = (
        "KUBECONFIG=$HOME/.kube/cl-al-ops.yaml kubectl get node " + SITE
        + " -o 'jsonpath={.status.conditions[?(@.type==\"Ready\")].status}'"
    )
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "h200", remote], capture_output=True, text=True)
    return r.stdout.strip()


def running_tasks() -> int:
    """엣지 노드 컨테이너 안 containerd 에서 RUNNING 인 컨테이너 수(pause 포함)."""
    out = sh(f"docker exec kubeedge-{SITE} ctr -n k8s.io tasks ls")
    return sum("RUNNING" in line for line in out.splitlines())


def edge_tick_count() -> int:
    """엣지에 쌓인 tick 로그 줄 수(중앙을 거치지 않고 엣지 파일에서 직접 센다)."""
    out = sh(f"docker exec kubeedge-{SITE} sh -c 'cat /var/log/pods/default_{POD}_*/tick/*.log 2>/dev/null | wc -l'")
    return int(out or 0)


def wait_until(pred, timeout_s: float) -> float | None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        if pred():
            return round(time.monotonic() - t0, 1)
        time.sleep(POLL_S)
    return None


def main() -> None:
    assert cloud_ready() == "True", "시작 전에 site-a 가 Ready 여야 한다"
    ticks_before = edge_tick_count()
    tasks_before = running_tasks()

    sh(f"{EDGE} cut {SITE}")
    t_cut = time.monotonic()
    to_notready = wait_until(lambda: cloud_ready() != "True", 300)

    remain = OFFLINE_HOLD_S - (time.monotonic() - t_cut)
    if remain > 0:
        time.sleep(remain)
    offline_s = round(time.monotonic() - t_cut, 1)
    tasks_offline = running_tasks()
    ticks_offline = edge_tick_count()

    sh(f"{EDGE} heal {SITE}")
    to_ready = wait_until(lambda: cloud_ready() == "True", 300)

    result = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "site": SITE,
        "poll_interval_s": POLL_S,
        "offline_duration_s": offline_s,
        "cloud_seconds_to_not_ready": to_notready,
        "cloud_seconds_to_ready_after_heal": to_ready,
        "edge_running_tasks_before": tasks_before,
        "edge_running_tasks_while_offline": tasks_offline,
        "edge_tick_lines_before": ticks_before,
        "edge_tick_lines_after_offline": ticks_offline,
        "edge_tick_lines_added_while_offline": ticks_offline - ticks_before,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
