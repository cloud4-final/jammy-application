# k3s node-monitor-grace-period=20s

Adds `kube-controller-manager-arg: ["node-monitor-grace-period=20s"]` to
`/etc/rancher/k3s/config.yaml`. kubelet `node-status-update-frequency` stays default.

    ops/k3s/apply-grace.sh cp-main        # one server per call on live sites
    ops/k3s/revert-grace.sh cp-main       # restores config.yaml.bak-20261205 byte for byte
    ops/k3s/test-grace.sh                 # offline test with a fake ssh

Servers: cp-main, cp-a1, cp-a2 (site A, etcd), cp-b2 (site B, sqlite).
The scripts reach a server with `ssh <server> 'sudo -n sh -s'` and run kubectl
on the server itself. No local kubeconfig or tunnel is needed.

Apply requires a healthy cluster first. Revert does not, so it can repair a
broken server. An existing `kube-controller-manager-arg` key is never changed:
the script stops with exit 1; merge it by hand.

k3s ships no etcdctl. The etcd check is `http://127.0.0.1:2381/health` on each
etcd server.

k3d rehearsal: `GRACE_EXEC=docker GRACE_ETCD_NODES="<server containers>"`.
