"""Label Studio REST 호출(자동 라벨 워커·검수 봇 공용). 표준 라이브러리만 쓴다."""
import json
import os
import urllib.request

LS = os.environ.get("LS_URL", "http://label-studio.hitl.svc:8080")
TOKEN = os.environ.get("LS_TOKEN", "")
PROJECT_TITLE = os.environ.get("LS_PROJECT", "eurosat-review")
CLASSES = ["AnnualCrop", "Forest", "HerbaceousVegetation", "Highway", "Industrial", "Pasture", "PermanentCrop",
           "Residential", "River", "SeaLake"]
CONFIG = ('<View><Image name="image" value="$image"/><Choices name="label" toName="image" choice="single" showInLine="true">'
          + "".join(f'<Choice value="{c}"/>' for c in CLASSES) + "</Choices></View>")


def call(method: str, path: str, body=None):
    req = urllib.request.Request(LS + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": f"Token {TOKEN}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        raw = r.read()
    return json.loads(raw) if raw else None


def project_id() -> int:
    res = call("GET", "/api/projects/?page_size=100")
    for p in res.get("results", res if isinstance(res, list) else []):
        if p["title"] == PROJECT_TITLE:
            return p["id"]
    return call("POST", "/api/projects/", {"title": PROJECT_TITLE, "label_config": CONFIG})["id"]
