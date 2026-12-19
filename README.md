# Event-Driven Streaming, Service Mesh & Scale-to-Zero EKS Platform (Project 2)

An event-driven Kubernetes platform built on Amazon EKS (`ap-southeast-2`) featuring explicit raw Terraform IaC, AWS EBS CSI IRSA storage, **Istio Service Mesh** (strict mTLS & traffic routing), **Strimzi Apache Kafka** (ZooKeeper-less KRaft mode), and **KEDA** scale-to-zero consumer autoscaling.

## Architecture & GitOps Waves
* **Day-0 Terraform (`terraform/runtime/`):** Explicit VPC, Private Subnets, OIDC IRSA, AWS EBS CSI Driver, Karpenter v1 (`IMDSv2 hop-limit=1`), and Argo CD bootstrap.
* **Wave 0 (`gitops/wave-0-mesh-storage.yaml`):** Istio Service Mesh (`base` + `istiod`), Strimzi Kafka Operator, and KEDA Operator.
* **Wave 1 (`gitops/wave-1-streaming.yaml`):** KRaft Apache Kafka Cluster (`my-cluster` backed by EBS PersistentVolumes) & `orders-events` topic.
* **Wave 2 (`gitops/wave-2-apps.yaml`):** FastAPI Kafka Producer/Consumer, Istio `STRICT` mTLS `PeerAuthentication` + `VirtualService`, and KEDA `ScaledObject` (`0 -> 5` replicas on Kafka consumer lag).
