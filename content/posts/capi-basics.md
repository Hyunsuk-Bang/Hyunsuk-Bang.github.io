+++
title = "Cluster API, piece by piece"
date = 2026-12-10
draft = false
tags = ["kubernetes", "cluster-api", "homelab"]
description = "Notes from learning Cluster API: the core objects, the providers, and how they fit together in my homelab."
ShowToc = true
+++

## Why I'm learning Cluster API

I'm learning Cluster API because it's cool! Being able to manage the entire lifecycle of a Kubernetes cluster with a couple of operators lets me create and destroy Kubernetes clusters on my homelab easily, just like I'm using a cloud provider, and, once I wire it up, upgrade them too.

## Two kinds of clusters

To set the stage, there are two types of clusters in my homelab: the management cluster and the tenant clusters. The management cluster is where the CAPI operators run to manage the lifecycle of tenant clusters. In my setup, I also run hosted control planes there: instead of control-plane nodes, each tenant's API server, scheduler, and controller-manager run as pods. The benefits of this model are an extremely fast control-plane spin-up time (25 seconds for my latest tenant; the whole cluster with two workers took about 2 minutes, mostly VM clone and boot) and being able to expose each API server with a Service of type LoadBalancer, an Ingress, or a Gateway. The management cluster itself is provisioned with kubespray.

## Core objects and providers

As I mentioned, in CAPI most Kubernetes-related objects, such as the kubeadm bootstrap config, machines (nodes), and the cluster itself, are described as Custom Resources in the management cluster, and operators reconcile them. In the CAPI world, these operators are called providers.
```
# From a management cluster node
kubectl get providers.clusterctl.cluster.x-k8s.io -A
NAMESPACE                       NAME                     AGE     TYPE                     PROVIDER      VERSION
caaph-system                    addon-helm               3d16h   AddonProvider            helm          v0.6.4
capi-ipam-in-cluster-system     ipam-in-cluster          3d16h   IPAMProvider             in-cluster    v1.0.3
capi-kubeadm-bootstrap-system   bootstrap-kubeadm        3d16h   BootstrapProvider        kubeadm       v1.13.1
capi-system                     cluster-api              3d16h   CoreProvider             cluster-api   v1.13.1
capmox-system                   infrastructure-proxmox   3d16h   InfrastructureProvider   proxmox       v0.8.1
kamaji-system                   control-plane-kamaji     3d16h   ControlPlaneProvider     kamaji        v0.19.0
```
CAPI splits this into multiple components because of the sheer complexity of managing Kubernetes clusters. There are numerous places where things can go wrong. Just in my homelab, I've had VMs left stopped because Proxmox refused to clone a template onto a different node, kubelets crash-looping on Kubernetes 1.34 because two feature gates were missing from the bootstrap config, and a hosted control plane that wouldn't delete because the Kamaji operator was crash-looping and its finalizers never cleared. Those are three different layers: infrastructure (capmox), node bootstrap (kubeadm), and control plane (Kamaji).
Splitting lifecycle management into multiple providers lets each provider's maintainers focus on their own domain.

CAPI also needs to be modular to support multiple vendors. It should stay an interface, so that each vendor can build its own provider with its own business logic.

The core objects (`cluster.x-k8s.io`), with rough Kubernetes analogies:

| Object | What it does | Kubernetes analogy |
|---|---|---|
| Machine | one node's desired state | Pod |
| MachineSet | keeps N identical Machines | ReplicaSet |
| MachineDeployment | rolls out MachineSets for changes | Deployment |
| Cluster | root: CIDRs, endpoint, two references | |
| MachineHealthCheck | marks unhealthy Machines so their owner replaces them | |
| ClusterResourceSet | applies YAML from ConfigMaps/Secrets to matching clusters | |
| ClusterClass | a template for whole clusters | |

## Machine

A Machine is NOT really a worker node. It contains pointers to the actual VM, the Kubernetes cluster, the kubeadm bootstrap config, and all the other details needed.

```
spec:
  bootstrap:
    configRef:
      apiGroup: bootstrap.cluster.x-k8s.io
      kind: KubeadmConfig
      name: hbang-worker-lab01-gc2rt-6xlj7
    dataSecretName: hbang-worker-lab01-gc2rt-6xlj7
  clusterName: hbang
  deletion:
    nodeDeletionTimeoutSeconds: 10
  infrastructureRef:
    apiGroup: infrastructure.cluster.x-k8s.io
    kind: ProxmoxMachine
    name: hbang-worker-lab01-gc2rt-6xlj7
  providerID: proxmox://8a8a6587-6763-4654-89ce-f5b1222826ff
  version: v1.37.3
```
`spec.providerID` is filled in later, and the CAPI Machine controller uses it to find the actual worker node in the tenant cluster.
If the Proxmox VM is running but the Machine is stuck in the Provisioning phase, there's a high chance that bootstrapping or joining the worker node is having an issue (or that the QEMU guest agent isn't answering, since capmox waits for it too).

## The Machine's two halves: bootstrap and infrastructure

The `Machine` above carries `spec.bootstrap` and `spec.infrastructureRef`. The Secret named in `spec.bootstrap` contains a format and a value that the infrastructure provider hands to the VM (capmox attaches it as a cloud-init ISO), and cloud-init on the VM uses it to join the node to the cluster.

```
kubectl get secret -n hbang hbang-worker-lab01-gc2rt-6xlj7  -ojson | jq .data.format | tr -d '"' | base64 -d
cloud-config
```

```
kubectl get secret -n hbang hbang-worker-lab01-gc2rt-6xlj7  -ojson | jq .data.value | tr -d '"' | base64 -d
## template: jinja
#cloud-config

write_files:
-   path: /run/kubeadm/kubeadm-join-config.yaml
    owner: root:root
    permissions: '0640'
    content: |
      ---
      apiVersion: kubeadm.k8s.io/v1beta4
      discovery:
        bootstrapToken:
          apiServerEndpoint: 172.17.0.2:6443
          caCertHashes:
          - sha256:c648c3711c4dab3be54f5b69982575c94ebcbbf16dd2b404af7ba1beda23bcda
          token: <redacted>
      kind: JoinConfiguration
      nodeRegistration:
        kubeletExtraArgs:
        - name: feature-gates
          value: KubeletCrashLoopBackOffMax=true,KubeletEnsureSecretPulledImages=true
        - name: provider-id
          value: proxmox://{{ ds.meta_data.instance_id }}
        taints:
        - effect: NoSchedule
          key: node.cluster.x-k8s.io/uninitialized

-   path: /run/cluster-api/placeholder
    owner: root:root
    permissions: '0640'
    content: "This placeholder file is used to create the /run/cluster-api sub directory in a way that is compatible with both Linux and Windows (mkdir -p /run/cluster-api does not work with Windows)"
runcmd:
  - kubeadm join --config /run/kubeadm/kubeadm-join-config.yaml  && echo success > /run/cluster-api/bootstrap-success.complete
```
In our example, we only see a `JoinConfiguration` because every `Machine` here is a worker node. I'm not using kubeadm for the control plane at all (the hosted control-plane provider, Kamaji, runs it as pods).

Moving on to the infrastructure ref: the ProxmoxMachine named `hbang-worker-lab01-gc2rt-6xlj7` in our example contains the details of the actual VM: disks, CPU, memory, network, and more.
```
kubectl get proxmoxmachine hbang-worker-lab01-gc2rt-6xlj7 -n hbang -oyaml | yq -y .spec
disks:
  bootVolume:
    disk: scsi0
    sizeGb: 40
format: raw
full: true
memoryMiB: 4096
network:
  networkDevices:
    - bridge: vmbr0
      defaultIPv4: true
      defaultIPv6: true
      model: virtio
      name: net0
      vlan: 30
numCores: 2
numSockets: 1
providerID: proxmox://8a8a6587-6763-4654-89ce-f5b1222826ff
sourceNode: lab01
templateID: 106
virtualMachineID: 100
```

## MachineSet and MachineDeployment

In Kubernetes, a Deployment owns ReplicaSets, and kube-controller-manager reconciles both: the ReplicaSet controller decides how many pods are running, and the Deployment controller handles rollouts (including `kubectl rollout restart`) by creating a new ReplicaSet. Just like this, in CAPI, we have MachineDeployment and MachineSet. A MachineSet keeps the replica count of the Machines I described above. When the MachineDeployment's template changes (for example, the Kubernetes version or the ProxmoxMachineTemplate it points to), it creates a new MachineSet (just like a Deployment creating a new ReplicaSet), new Machines are provisioned, and the old MachineSet gets scaled down. Changing only the replica count just scales the current MachineSet.
```
 kubectl get machinedeployments.cluster.x-k8s.io -n hbang hbang-worker-lab01 -oyaml | yq -y .spec
clusterName: hbang
replicas: 1
rollout:
  strategy:
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
    type: RollingUpdate
(...omitted for brevity...)
```

For example, to change a worker's VM size, I create a new template and point the MachineDeployment at it, which triggers a rollout. How many Machines are spun up and scaled down at a time follows its `.spec.rollout.strategy`.

## Cluster and the infrastructure cluster
Like a Machine, a Cluster object is NOT really the cluster. It's mostly pointers. It holds two values, the pod and Service CIDRs and the API server endpoint, and two references: `controlPlaneRef` and `infrastructureRef`.

It actually has the same shape as a Machine. A Machine points to a bootstrap config and a ProxmoxMachine, which is one VM. A Cluster points to a control plane and a ProxmoxCluster, which holds what all the VMs in the cluster share.

```
kubectl get clusters hbang -n hbang -oyaml | yq -y .spec
clusterNetwork:
  pods:
    cidrBlocks:
      - 10.244.0.0/16
  services:
    cidrBlocks:
      - 10.96.0.0/16
controlPlaneEndpoint:
  host: 172.17.0.2
  port: 6443
controlPlaneRef:
  apiGroup: controlplane.cluster.x-k8s.io
  kind: KamajiControlPlane
  name: hbang
infrastructureRef:
  apiGroup: infrastructure.cluster.x-k8s.io
  kind: ProxmoxCluster
  name: hbang
```

```
 kubectl get proxmoxclusters.infrastructure.cluster.x-k8s.io  -n hbang hbang -oyaml | yq -y .spec
controlPlaneEndpoint:
  host: 172.17.0.2
  port: 6443
credentialsRef:
  name: hbang-proxmox-credentials
  namespace: hbang
dnsServers:
  - 8.8.8.8
  - 1.1.1.1
externalManagedControlPlane: true
ipv4Config:
  addresses:
    - 10.100.0.10-10.100.0.199
  gateway: 10.100.0.1
  metric: 100
  prefix: 24
```

CAPI core doesn't understand any of the Proxmox-specific fields. It only reads a few fields that every infrastructure provider agrees to expose, such as whether the infrastructure is ready and the endpoint. That's why my Cluster object would look the same if I swapped ProxmoxCluster for AWSCluster.
