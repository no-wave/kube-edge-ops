#!/usr/bin/env bash
# H200 서버에 Docker 를 기존 kubeadm 클러스터와 격리해서 설치한다.
#   - Docker 정적 바이너리(docker, dockerd, docker-proxy, docker-init)만 /usr/local/bin 에 넣는다
#   - 기존 /usr/local/bin/containerd·/usr/local/sbin/runc 는 덮어쓰지 않는다
#   - kubelet 이 쓰는 containerd(/run/containerd) 와 별개인 containerd 인스턴스를 따로 띄운다
#   - iptables FORWARD 기본 정책을 바꾸지 않는다(ip-forward-no-drop)
#   - NVIDIA 런타임은 GPU Operator 가 설치한 툴킷(/usr/local/nvidia/toolkit)을 쓴다
# 실행: sudo bash install-docker.sh <docker 그룹에 넣을 사용자>
set -euo pipefail

DOCKER_VER="29.10.1"
TARGET_USER="${1:-${SUDO_USER:-}}"
BIN=/usr/local/bin
DC_ROOT=/var/lib/docker-containerd
DC_STATE=/run/docker-containerd
DC_SOCK=$DC_STATE/containerd.sock
NV_RUNTIME=/usr/local/nvidia/toolkit/nvidia-container-runtime

[ "$(id -u)" = 0 ] || { echo "sudo 로 실행한다"; exit 1; }
[ -n "$TARGET_USER" ] || { echo "사용자 이름을 인자로 준다"; exit 1; }

echo "== 설치 전 상태"
systemctl is-active containerd kubelet
FWD_BEFORE=$(iptables -S FORWARD | head -1)
echo "FORWARD 정책: $FWD_BEFORE"

for f in docker dockerd docker-proxy docker-init; do
  if [ -e "$BIN/$f" ]; then echo "$BIN/$f 가 이미 있다. 중단한다"; exit 1; fi
done
[ -x "$NV_RUNTIME" ] || { echo "$NV_RUNTIME 이 없다. 중단한다"; exit 1; }

echo "== Docker $DOCKER_VER 정적 바이너리 받기"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
curl -fsSL "https://download.docker.com/linux/static/stable/x86_64/docker-${DOCKER_VER}.tgz" -o "$TMP/docker.tgz"
tar -xzf "$TMP/docker.tgz" -C "$TMP"
for f in docker dockerd docker-proxy docker-init; do
  install -m 0755 "$TMP/docker/$f" "$BIN/$f"
done

echo "== Docker 전용 containerd 인스턴스"
mkdir -p /etc/docker-containerd "$DC_ROOT"
cat > /etc/docker-containerd/config.toml <<EOF
version = 3
root = "$DC_ROOT"
state = "$DC_STATE"
disabled_plugins = ["io.containerd.grpc.v1.cri"]
[grpc]
  address = "$DC_SOCK"
[ttrpc]
  address = "$DC_STATE/containerd.sock.ttrpc"
[debug]
  address = "$DC_STATE/debug.sock"
EOF

cat > /etc/systemd/system/docker-containerd.service <<EOF
[Unit]
Description=containerd for Docker (kubelet 의 containerd 와 별개)
After=network.target
[Service]
ExecStart=$BIN/containerd --config /etc/docker-containerd/config.toml
Restart=always
Delegate=yes
KillMode=process
LimitNOFILE=infinity
[Install]
WantedBy=multi-user.target
EOF

echo "== dockerd 설정"
mkdir -p /etc/docker
cat > /etc/docker/daemon.json <<EOF
{
  "containerd": "$DC_SOCK",
  "ip-forward-no-drop": true,
  "runtimes": { "nvidia": { "path": "$NV_RUNTIME" } }
}
EOF

cat > /etc/systemd/system/docker.service <<EOF
[Unit]
Description=Docker Engine
After=network-online.target docker-containerd.service
Requires=docker-containerd.service
[Service]
ExecStart=$BIN/dockerd
Restart=always
Delegate=yes
KillMode=process
LimitNOFILE=infinity
[Install]
WantedBy=multi-user.target
EOF

getent group docker >/dev/null || groupadd docker
usermod -aG docker "$TARGET_USER"

systemctl daemon-reload
systemctl enable --now docker-containerd.service docker.service

echo "== 설치 후 확인"
# dockerd 가 소켓을 열 때까지 기다린다(2026-11-26 첫 실행 때 여기서 경쟁 상태로 멈췄다)
for _ in $(seq 1 30); do [ -S /var/run/docker.sock ] && break; sleep 1; done
docker version --format 'docker {{.Server.Version}}'
systemctl is-active containerd kubelet docker-containerd docker
FWD_AFTER=$(iptables -S FORWARD | head -1)
echo "FORWARD 정책: $FWD_AFTER"
[ "$FWD_BEFORE" = "$FWD_AFTER" ] || echo "경고: FORWARD 정책이 바뀌었다"
echo "kubelet containerd 소켓: $(ls /run/containerd/containerd.sock)"
echo "docker containerd 소켓: $(ls $DC_SOCK)"
echo "완료. $TARGET_USER 는 다시 로그인해야 docker 그룹이 적용된다"
