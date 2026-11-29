"""18장 플릿 대시보드 JSON 을 만든다 — 세 루프(IoT·비전·LLM)와 플릿 상태를 한 화면에 둔다.

  python lab/code/ch18/dashboard.py > /tmp/fleet.json
  kubectl -n observe create configmap fleet-dashboard --from-file=fleet.json=/tmp/fleet.json --dry-run=client -o yaml | kubectl apply -f -
줄마다 한 묶음: 플릿(연결·업링크·버전 편차) / IoT(드리프트·오경보율·지연 라벨·엣지 재학습) / 비전(AL 선별·백프레셔·shadow) / LLM(SLM 처리량)
"""
import json

ROWS = [
    ("플릿", [
        ("엣지 연결(remote write 표본 최신 시각과의 차, 초)", "time() - max by (site) (prometheus_remote_storage_queue_highest_sent_timestamp_seconds)", "s"),
        ("사이트 업링크(remote write, B/s)", "sum by (site) (rate(prometheus_remote_storage_bytes_total[1m]))", "Bps"),
        ("AL 후보 업링크(B/s)", "sum by (site) (rate(edge_al_upload_bytes_total[1m]))", "Bps"),
        ("라벨 표본 업링크(B/s)", "sum by (site) (rate(edge_labeler_upload_bytes_total[1m]))", "Bps"),
        ("IoT 모델 버전 수(1 이면 플릿이 한 판본)", "count(count by (digest) (edge_select_model_info))", "none"),
        ("사이트별 IoT 모델 다이제스트", "max by (site, digest) (edge_select_model_info)", "none"),
    ]),
    ("IoT 센서 루프", [
        ("엣지 드리프트 판정(1 = 감지)", "max by (site, detector) (edge_select_drift)", "none"),
        ("오경보율(최근 200건)", "max by (site) (edge_select_alarm_ratio)", "percentunit"),
        ("지연 라벨 도착(분당)", "sum by (site, source) (rate(edge_labeler_labels_total[5m])) * 60", "none"),
        ("엣지 재학습 사건", "sum by (site, event) (increase(edge_retrain_events_total[10m]))", "none"),
    ]),
    ("비전 루프", [
        ("AL 업로드(초당 장)", "sum by (site) (rate(edge_al_uploads_total[1m]))", "none"),
        ("백프레셔 계수", "max by (site) (edge_al_backpressure_factor)", "none"),
        ("창 평균 엔트로피", "max by (site) (edge_al_window_entropy)", "none"),
        ("shadow 일치율", "sum by (site) (rate(edge_shadow_agree_total[5m])) / sum by (site) (rate(edge_shadow_frames_total[5m]))", "percentunit"),
    ]),
    ("LLM 루프", [
        ("엣지 SLM 생성 속도(tok/s)", "sum by (site) (rate(llamacpp:tokens_predicted_total[1m]))", "none"),
        ("엣지 SLM 프롬프트 처리(tok/s)", "sum by (site) (rate(llamacpp:prompt_tokens_total[1m]))", "none"),
        ("엣지 SLM 처리 중 요청", "max by (site) (llamacpp:requests_processing)", "none"),
    ]),
]


def build() -> dict:
    panels, y, pid = [], 0, 1
    for title, items in ROWS:
        panels.append({"id": pid, "type": "row", "title": title, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "collapsed": False})
        pid += 1
        y += 1
        for i, (name, expr, unit) in enumerate(items):
            panels.append({"id": pid, "type": "timeseries", "title": name, "datasource": {"type": "prometheus", "uid": "prom"},
                           "gridPos": {"x": (i % 3) * 8, "y": y + (i // 3) * 7, "w": 8, "h": 7},
                           "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
                           "targets": [{"refId": "A", "expr": expr, "legendFormat": "__auto"}]})
            pid += 1
        y += ((len(items) + 2) // 3) * 7
    return {"uid": "cl-al-ops-fleet", "title": "CL·AL Ops 플릿", "schemaVersion": 41, "version": 1, "editable": False,
            "time": {"from": "now-30m", "to": "now"}, "refresh": "10s", "panels": panels, "tags": ["cl-al-ops"]}


if __name__ == "__main__":
    print(json.dumps(build(), ensure_ascii=False, indent=1))
