#!/bin/sh
# 엣지 노드 컨테이너 진입 스크립트
#   필요한 환경 변수: NODE_NAME, CLOUD_HOST, EDGE_TOKEN, POD_CIDR
#   선택: NODE_LABELS(k=v,k=v)
set -eu

# cgroup v2: 하위 cgroup 컨트롤러를 켤 수 있게 프로세스를 /init 으로 옮긴다
if [ -f /sys/fs/cgroup/cgroup.controllers ]; then
  mkdir -p /sys/fs/cgroup/init
  xargs -rn1 < /sys/fs/cgroup/cgroup.procs > /sys/fs/cgroup/init/cgroup.procs || :
  sed -e 's/ / +/g' -e 's/^/+/' < /sys/fs/cgroup/cgroup.controllers > /sys/fs/cgroup/cgroup.subtree_control || :
fi

# 엣지 파드용 CNI: 사이트마다 다른 대역을 쓰는 bridge + host-local
mkdir -p /etc/cni/net.d
cat > /etc/cni/net.d/10-edge-bridge.conflist <<EOF
{
  "cniVersion": "1.0.0",
  "name": "edge-bridge",
  "plugins": [
    { "type": "bridge", "bridge": "cni0", "isGateway": true, "ipMasq": true,
      "ipam": { "type": "host-local", "ranges": [[{ "subnet": "${POD_CIDR}" }]], "routes": [{ "dst": "0.0.0.0/0" }] } },
    { "type": "portmap", "capabilities": { "portMappings": true } },
    { "type": "loopback" }
  ]
}
EOF

# containerd: CNI 바이너리 경로를 Ubuntu 패키지 위치로 맞춘다
#   containerd 2.x 의 CRI 이미지 받기는 기본으로 transfer 서비스가 하는데, 그 경로는 certs.d 미러(hosts.toml)를 읽지 않았다.
#   use_local_image_pull = true 로 CRI 자체 받기를 써서 미러를 타게 한다(6장, 2026-11-26 확인)
mkdir -p /etc/containerd
if [ ! -f /etc/containerd/config.toml ]; then
  containerd config default \
    | sed -e "s#bin_dirs = \['/opt/cni/bin'\]#bin_dirs = ['/usr/lib/cni']#" \
          -e "s#use_local_image_pull = false#use_local_image_pull = true#" \
    > /etc/containerd/config.toml
fi
# 레지스트리 미러(6장): registry.cl-al-ops.local 은 이 노드의 엣지 Zot(127.0.0.1:5000)에서 받는다
mkdir -p /etc/containerd/certs.d/registry.cl-al-ops.local
cat > /etc/containerd/certs.d/registry.cl-al-ops.local/hosts.toml <<'EOF'
server = "http://registry.cl-al-ops.local"

[host."http://127.0.0.1:5000"]
  capabilities = ["pull", "resolve"]
EOF
containerd > /var/log/containerd.log 2>&1 &
for _ in $(seq 1 30); do [ -S /run/containerd/containerd.sock ] && break; sleep 1; done

# EdgeCore 설정: 처음 한 번만 기본값을 만들고 환경 변수로 고친다
mkdir -p /etc/kubeedge/config
CFG=/etc/kubeedge/config/edgecore.yaml
if [ ! -f "$CFG" ]; then
  edgecore --defaultconfig > "$CFG.default"
  python3 /usr/local/bin/patch-edgecore-config.py "$CFG.default" "$CFG"
fi
exec edgecore --config "$CFG"
