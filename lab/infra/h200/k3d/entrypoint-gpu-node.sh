#!/bin/sh
# cgroup v2 에서 컨테이너 안의 K3s 가 하위 cgroup 컨트롤러를 켤 수 있게 한다(k3d 의 cgroupv2 진입 스크립트와 같은 처리)
set -e
if [ -f /sys/fs/cgroup/cgroup.controllers ]; then
  mkdir -p /sys/fs/cgroup/init
  xargs -rn1 < /sys/fs/cgroup/cgroup.procs > /sys/fs/cgroup/init/cgroup.procs || :
  sed -e 's/ / +/g' -e 's/^/+/' < /sys/fs/cgroup/cgroup.controllers > /sys/fs/cgroup/cgroup.subtree_control || :
fi
exec /opt/k3s/bin/k3s "$@"
