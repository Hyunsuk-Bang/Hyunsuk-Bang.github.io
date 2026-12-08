+++
title = "My homelab"
date = 2026-12-07
draft = false
tags = ["homelab", "kubernetes", "proxmox"]
description = "Six mini PCs in a closet: the hardware, hosted control planes on a management cluster, and Cluster API."
ShowToc = false
+++

## Why a homelab

The reason why I built this homelab... is because I wanted to build a homelab!
I know... It is as expensive as any other man's hobby you could imagine. However, this hobby gives me autonomy over networking with VLANs and BGP. Moreover, it allows me to build Kubernetes with the freedom to break, rebuild, and tinker. Kubernetes also allows me to build an operator to automate my homelab. So building a homelab lets me run lots of cool stuff at my own pace.

## What's in the rack

![Homelab rack](/images/homelab/rack.jpg)

Everything lives on a small TecMojo open-frame rack in a closet. Going from top to bottom:

On top sit two boxes. The tall one is the AT&T BGW320, the fiber gateway from my ISP. Next to it is a UniFi Express 7, which is the actual router for the lab. It handles the VLANs, and it also peers BGP with my Kubernetes cluster, which I'll get to later.

The top shelf has a UniFi Switch Flex 2.5G. All six mini PCs plug into it, and every one of them links at 2.5 Gb/s.

The middle shelf has three ASUS NUC 15 Pros, labeled LAB01 to LAB03. (Intel handed its NUC line over to ASUS in 2023, which is why it's an "Intel NUC from ASUS".) They run Proxmox, and they're where the VMs for my test clusters live.

The bottom shelf has three Beelink SER5 MAX boxes, labeled MGMT01 to MGMT03. They're the newest part of the lab. I bought them in December 2026 to run my management cluster, the Kubernetes cluster that creates and manages all the other clusters. The photo was taken the evening they took over that job.

| | LAB01–03 | MGMT01–03 |
|---|---|---|
| Model | ASUS NUC 15 Pro | Beelink SER5 MAX |
| CPU | Intel Core Ultra 5 225H (14 cores) | AMD Ryzen 7 7735U (8 cores, 16 threads) |
| RAM | 96 GB | 24 GB |
| Storage | 1 TB NVMe (Samsung 990 EVO Plus) | 500 GB NVMe |
| Network | 2.5 GbE | 2.5 GbE |
| Runs | Proxmox VE 9.1 | Kubernetes 1.36 |

Out of frame are a CyberPower GX1500U UPS and a Raspberry Pi that reads its power metrics. Everything on the UPS uses about 75 W.

## What runs on it

The two groups of mini PCs have different jobs.

MGMT01–03 form the management cluster, and it runs hosted control planes for my other clusters. Each cluster's API server, controller manager and scheduler run as ordinary pods on the management cluster, instead of on control-plane machines of their own. (I use Kamaji for this.)

LAB01–03 run Proxmox, and their VMs can be added to those clusters as worker nodes. When a cluster needs a worker, a VM is cloned from a prebuilt image on one of the NUCs and joins the cluster.

All of this is managed by Cluster API, which runs on the management cluster. I describe a cluster as Kubernetes objects, and Cluster API creates the hosted control plane and the worker VMs to match.

This is also where BGP comes in. Each hosted control plane gets its own IP address, and Cilium on the management cluster announces those addresses to the UniFi gateway over BGP, so the rest of my network can reach every cluster's API server.

## Loose ends

I haven't decided what will run on the tenant clusters, the clusters the management cluster creates. Right now the lab is good at creating clusters and deleting them again, but nothing lives on them yet.
