"""14장 증류 TrainJob 을 내고 결과를 받는다.

  lab/.venv/bin/python -u lab/code/ch14/run_distill.py [tag]
전제: 터널, kubectl -n data port-forward svc/s3 18333:8333, 13장 stages.json·p2 후보
결과: lab/results/ch14/distill.json
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch11"))
sys.path.insert(0, str(ROOT / "code" / "ch13"))
import al_select_e2e as ase  # noqa: E402
import retrain_flow as rf  # noqa: E402
from retrain_e2e import wait_trainjob  # noqa: E402

CODE = ROOT / "code"
OUT = ROOT / "results" / "ch14" / "distill.json"


def code_configmap() -> None:
    files = [CODE / "ch14" / "distill.py", CODE / "ch13" / "train_cl.py", CODE / "ch11" / "train_student.py",
             CODE / "ch11" / "corrupt.py"]
    cm = ase.kubectl("-n", "train-eval", "create", "configmap", "ch14-code", *[f"--from-file={f}" for f in files],
                     "--dry-run=client", "-o", "json")
    ase.kubectl("apply", "-f", "-", inp=cm)


def main() -> None:
    tag = sys.argv[1] if len(sys.argv) > 1 else "d1"
    extra = " ".join(sys.argv[2:])          # 예) --unlabeled stream --variants kd_p2
    out = OUT if tag == "d1" else OUT.with_name(f"distill_{tag}.json")
    stages = json.loads((ROOT / "results" / "ch13" / "stages.json").read_text())
    keys = [s["materialize"]["key"] for s in stages["stages"]]
    p2 = f"eurosat/models/cl-{stages['tag']}-p2/model.pt"
    code_configmap()
    name = f"distill-{tag}"
    tj = rf.trainjob(name, [])
    tr = tj["spec"]["trainer"]
    tr["command"] = ["sh", "-c", "pip -q install --target /tmp/py boto3==1.44.2 onnx==1.23.2 && PYTHONPATH=/tmp/py "
                     f"python -u /code/distill.py --tag {tag} --p2 {p2} --stages {' '.join(keys)} {extra}"]
    tr["env"].append({"name": "TEACHER_URL", "value": "http://teacher.hitl.svc:8000"})
    tr["resourcesPerNode"]["limits"]["memory"] = "32Gi"
    pod = tj["spec"]["runtimePatches"][0]["trainingRuntimeSpec"]["template"]["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]["spec"]
    pod["volumes"][0]["configMap"]["name"] = "ch14-code"
    ase.kubectl("-n", "train-eval", "delete", "trainjob", name, "--ignore-not-found")
    ase.kubectl("apply", "-f", "-", inp=json.dumps(tj))
    wall = wait_trainjob(name)
    res = json.loads(ase.s3_client().get_object(Bucket="datasets", Key=f"eurosat/distill/{tag}/result.json")["Body"].read())
    res.update({"trainjob": name, "wall_s": round(wall, 1), "p2": p2, "stages": keys})
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(res, ensure_ascii=False, indent=2))
    print(json.dumps({"summary": res["summary"], "best": res["best"], "wall_s": res["wall_s"]}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
