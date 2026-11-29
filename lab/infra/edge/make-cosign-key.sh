#!/usr/bin/env bash
# 출고 서명 키를 Mac 에 만든다(6장). 개인 키·암호는 ~/.config/cl-al-ops/ 에만 두고 저장소에 넣지 않는다
#   공개 키는 엣지가 검증에 쓰도록 저장소 안 네 곳(fleet·엣지 비전·레지스트리)에 복사한다
#   이미 키가 있으면 새로 만들지 않고 공개 키 복사만 한다
# 필요: ~/.local/bin/cosign(3.1.6)
# 사용: lab/infra/edge/make-cosign-key.sh
set -euo pipefail
LAB=$(cd "$(dirname "$0")/../.." && pwd)
DIR=$HOME/.config/cl-al-ops
COSIGN=${COSIGN:-$HOME/.local/bin/cosign}
mkdir -p "$DIR"; chmod 700 "$DIR"
if [ ! -f "$DIR/cosign.key" ]; then
  [ -f "$DIR/cosign.password" ] || { openssl rand -hex 24 > "$DIR/cosign.password"; chmod 600 "$DIR/cosign.password"; }
  ( cd "$DIR" && COSIGN_PASSWORD=$(cat cosign.password) "$COSIGN" generate-key-pair >/dev/null )
  chmod 600 "$DIR/cosign.key"
  echo "새 키를 만들었다: $DIR/cosign.key"
fi
for d in fleet/apps/edge-model/base fleet/apps/edge-vision/base infra/edge/k8s/vision infra/h200/registry; do
  cp "$DIR/cosign.pub" "$LAB/$d/cosign.pub"
done
echo "공개 키를 복사했다(fleet 2곳, infra 2곳). fleet 은 lab/code/ch06/fleet.py sync 로 Gitea 에 올린다"
