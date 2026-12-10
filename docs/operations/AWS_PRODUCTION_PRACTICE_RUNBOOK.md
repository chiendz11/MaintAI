# Sổ Tay Thực Hành AWS Production (CI/CD, Scale, Drift & Model Rollout)

Tài liệu này hướng dẫn thực hành end-to-end trên cụm **AWS EKS Production (`maintai-v13-prod`)** sử dụng chiến lược **Two-Registry Promotion (GHCR -> AWS ECR)** kết hợp **GitOps (Argo CD + Argo CD Image Updater)**, **External Edge Simulator (Way 3b)**, **Drift Worker** và **Model Rollout (S3 -> SQS -> Argo Events -> Argo Workflows -> MLflow -> GitOps)**.

---

## Tổng Quan Thông Số Hạ Tầng

| Thành phần | Giá trị chuẩn Production |
| --- | --- |
| **AWS Account / Region / Profile** | `805751387723` / `ap-southeast-2` / `AWS_PROFILE=maintai-paid` |
| **EKS Cluster / Kubectl Context** | `maintai-v13-prod` / `maintai-paid-prod` |
| **Domain / Route 53** | `chienqtdemodeploy.app` (ALB `app`, Internal APIs `rag` + `processing`, NLB `mqtt`) |
| **Main Business UI** | `https://app.chienqtdemodeploy.app` (Cognito OAuth2 BFF + ISA-101 HMI Grid) |
| **Cognito User Pool** | `ap-southeast-2_gTHJmf8d4` |
| **External Edge Simulator UI** | `http://127.0.0.1:5174` (Control API `127.0.0.1:8005` -> MQTTS `mqtt.chienqtdemodeploy.app:8883`) |
| **Approved Datasets Bucket / SQS** | `s3://maintai-v13-prod-datasets-805751387723-ap-southeast-2` / `maintai-v13-prod-dataset-events` |
| **Model Artifacts Bucket** | `s3://maintai-v13-prod-artifacts-805751387723-ap-southeast-2` |
| **Repositories** | App: `chiendz11/MaintAI` · GitOps: `chiendz11/MaintAI-gitops` · Infra: `Maint-infrastructure` |

Thiết lập context `kubectl` trước khi chạy các lệnh bên dưới:

```bash
AWS_PROFILE=maintai-paid aws eks update-kubeconfig \
  --name maintai-v13-prod \
  --region ap-southeast-2 \
  --alias maintai-paid-prod
```

---

## 1. Lấy Mật Khẩu & Secrets Từ AWS Secrets Manager, Cognito & Grafana

Tất cả credential vận hành được quản lý trong **AWS Secrets Manager** (`maintai/v13/production/*`) và đồng bộ xuống cluster qua **External Secrets Operator (ESO)**. Không commit mật khẩu vào Git.

```bash
# 1) Liệt kê 17 secrets production trong AWS Secrets Manager
AWS_PROFILE=maintai-paid aws secretsmanager list-secrets \
  --region ap-southeast-2 \
  --filters Key=name,Values=maintai/v13/production/ \
  --query 'SecretList[].Name' --output table

# 2) Đọc giá trị JSON của một secret cụ thể (DB, Redis, Groq LLM, GitOps PAT...)
AWS_PROFILE=maintai-paid aws secretsmanager get-secret-value \
  --region ap-southeast-2 \
  --secret-id maintai/v13/production/business-database \
  --query SecretString --output text | python3 -m json.tool

# 3) Xem danh sách user trong Cognito User Pool
AWS_PROFILE=maintai-paid aws cognito-idp list-users \
  --region ap-southeast-2 \
  --user-pool-id ap-southeast-2_gTHJmf8d4

# Lưu ý: Cognito không cho đọc ngược mật khẩu plaintext.
# Có thể đặt lại mật khẩu vĩnh viễn cho tài khoản admin bằng lệnh sau:
AWS_PROFILE=maintai-paid aws cognito-idp admin-set-user-password \
  --region ap-southeast-2 \
  --user-pool-id ap-southeast-2_gTHJmf8d4 \
  --username admin@chienqtdemodeploy.app \
  --password '<NEW_STRONG_PASSWORD>' \
  --permanent

# 4) Lấy user & password đăng nhập Grafana trực tiếp từ Kubernetes Secret
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n monitoring \
  get secret monitoring-grafana -o jsonpath='{.data.admin-user}' | base64 -d && echo ""
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n monitoring \
  get secret monitoring-grafana -o jsonpath='{.data.admin-password}' | base64 -d && echo ""
```

---

## 2. Thực Hành App Rollout Từ CI Đến CD (Two-Registry Promotion)

Kiến trúc rollout chuẩn production tách **CI Registry (GHCR)** khỏi **Production Registry (AWS ECR)** và dùng **GitOps PR** làm cổng duyệt trước khi cập nhật cụm EKS:

```mermaid
flowchart LR
    A["1. Dev mở PR vào main"] --> B["2. MaintAI CI<br/>(Lint, Test, Contract, Build)"]
    B --> C["3. Squash-Merge vào main"]
    C --> D["4. publish-and-deploy.yml<br/>Build 1 lần -> GHCR sha-&lt;40&gt;"]
    D --> E["5. release-production.yml<br/>OIDC + Trivy CVE + crane copy -> ECR vX.Y.Z"]
    E --> F["6. Argo CD Image Updater<br/>ECR Pod Identity + semver -> Mở GitOps PR"]
    F --> G["7. MaintAI-gitops CI<br/>kustomize + kubeconform + guardrails"]
    G --> H["8. Merge GitOps PR -> Sync Argo CD<br/>RollingUpdate không gián đoạn"]
```

### Giai đoạn 1 — Dev sửa code & chạy CI tự động

1. Tạo nhánh feature trên `chiendz11/MaintAI` (ví dụ chỉnh sửa nhỏ giao diện trong `frontend/`), commit và mở PR vào `main`:

```bash
cd /home/chienqt/Dev/newBTL/MaintAI
git checkout main && git pull origin main
git checkout -b feat/practice-ui-badge
# Thực hiện thay đổi nhỏ trong frontend/, sau đó commit & push:
git add frontend/
git commit -m "chore(frontend): practice CI-to-CD rollout tag"
git push -u origin feat/practice-ui-badge
gh pr create --repo chiendz11/MaintAI --base main --head feat/practice-ui-badge \
  --title "chore(frontend): practice CI-to-CD rollout" \
  --body "Practice full CI -> GHCR -> ECR -> Image Updater -> Argo CD rollout."
```

2. Chờ toàn bộ checks của workflow CI ([`.github/workflows/ci.yml`](../../.github/workflows/ci.yml)) xanh, rồi **Squash-Merge** vào `main`:

```bash
gh pr checks --repo chiendz11/MaintAI --watch
gh pr merge --repo chiendz11/MaintAI --squash --delete-branch
git checkout main && git pull origin main
```

### Giai đoạn 2 — CD Stage 1: Build & Push 1 lần lên GHCR (`sha-<40>`)

Khi merge vào `main` có thay đổi trong thư mục app (`frontend/**`, `backend/**`, `processing/**`...), workflow [`.github/workflows/publish-and-deploy.yml`](../../.github/workflows/publish-and-deploy.yml) tự động chạy để build Docker image một lần duy nhất và gắn tag bất biến `ghcr.io/chiendz11/maintai-<service>:sha-<40>`.

```bash
# Theo dõi run mới nhất của publish-and-deploy.yml
gh run list --repo chiendz11/MaintAI --workflow publish-and-deploy.yml --limit 3
gh run watch --repo chiendz11/MaintAI
```

*(Nếu chỉ muốn chạy build lại một service mà không sửa code, có thể kích hoạt thủ công `gh workflow run publish-and-deploy.yml --repo chiendz11/MaintAI -f services=frontend`.)*

### Giai đoạn 3 — CD Stage 2: Trivy Scan & `crane copy` Digest GHCR -> AWS ECR (Không build lại)

Chọn tag SemVer kế tiếp chưa tồn tại trên ECR (kiểm tra tag hiện có trước rồi nâng bản, ví dụ `v1.4.3`), sau đó chạy [`.github/workflows/release-production.yml`](../../.github/workflows/release-production.yml):

```bash
# Kiểm tra các tag hiện tại trong ECR của frontend
AWS_PROFILE=maintai-paid aws ecr list-images \
  --region ap-southeast-2 \
  --repository-name maintai-v13-prod/frontend \
  --query 'imageIds[].imageTag' --output table

# Lấy đúng 40-char SHA đã build trên GHCR ở Giai đoạn 2 và promote sang ECR
SHA=$(git -C /home/chienqt/Dev/newBTL/MaintAI rev-parse HEAD)
gh workflow run release-production.yml --repo chiendz11/MaintAI \
  -f source_sha="$SHA" \
  -f release_tag=v1.4.3 \
  -f services=frontend \
  -f fail_on_cve=true

# Theo dõi workflow (GitHub OIDC assume role maintai-v13-prod-app-publisher -> Trivy -> crane copy)
gh run list --repo chiendz11/MaintAI --workflow release-production.yml --limit 3
gh run watch --repo chiendz11/MaintAI
```

### Giai đoạn 4 — CD Stage 3: Argo CD Image Updater -> GitOps PR -> RollingUpdate

1. Trong vòng **~2 phút**, `argocd-image-updater` (dùng `/scripts/ecr-login.sh` qua EKS Pod Identity và chiến lược `semver`) phát hiện tag `v1.4.3` mới trên ECR và tự mở PR có nhãn `production-release` trên `chiendz11/MaintAI-gitops`:

```bash
# Theo dõi log Image Updater nếu muốn kiểm chứng realtime
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n argocd \
  logs deploy/argocd-image-updater-controller -f --tail=30

# Liệt kê PR do Image Updater tự mở
gh pr list --repo chiendz11/MaintAI-gitops --label production-release
```

2. Chờ CI trên `MaintAI-gitops` (`kustomize` + `kubeconform` + guardrails) xanh, review diff và merge PR:

```bash
PR_NUM=$(gh pr list --repo chiendz11/MaintAI-gitops --label production-release --json number --jq '.[0].number')
gh pr checks "$PR_NUM" --repo chiendz11/MaintAI-gitops --watch
gh pr merge "$PR_NUM" --repo chiendz11/MaintAI-gitops --squash --delete-branch
```

3. Trigger Sync trên Argo CD cho `maintai-workloads` và kiểm chứng RollingUpdate không gián đoạn:

```bash
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n argocd \
  patch app maintai-workloads --type merge \
  -p '{"metadata":{"annotations":{"argocd.argoproj.io/refresh":"hard"}}}'

AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n argocd \
  patch app maintai-workloads --type merge \
  -p '{"operation":{"initiatedBy":{"username":"admin"},"sync":{"prune":true,"syncOptions":["ServerSideApply=true","RespectIgnoreDifferences=true"]}}}'

AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai \
  rollout status deploy/frontend --timeout=180s

AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai \
  get deploy frontend -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'
```

---

## 3. Thực Hành Quan Sát Scale (Way 3b + KEDA + HPA + Grafana)

1. Mở **Simulator UI** tại `http://127.0.0.1:5174` để bấm nút đổi tần số phát (`0.5 / 1 / 2 / 4 / 5 Hz`), hoặc gọi trực tiếp Control API (50 máy × 5 Hz = 250 msg/s):

```bash
# Đọc tần số hiện tại
curl -sf http://127.0.0.1:5174/api/v1/simulator/rate && echo ""

# Tăng tải lên 5.0 Hz để kích hoạt KEDA + HPA + Cluster Autoscaler
curl -sf -X PUT http://127.0.0.1:5174/api/v1/simulator/rate \
  -H 'Content-Type: application/json' -d '{"rate_hz": 5.0}' && echo ""

# Trả về 1.0 Hz sau khi quan sát xong
curl -sf -X PUT http://127.0.0.1:5174/api/v1/simulator/rate \
  -H 'Content-Type: application/json' -d '{"rate_hz": 1.0}' && echo ""
```

2. Quan sát autoscaling đồng thời trên K8s, Kafka consumer lag và Grafana:

```bash
# Terminal 1: Mở Grafana tại http://127.0.0.1:3000
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n monitoring \
  port-forward svc/monitoring-grafana 3000:80

# Terminal 2: Theo dõi KEDA ScaledObject, HPA và pod replicas
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai \
  get scaledobject,hpa,pods -w

# Terminal 3: Theo dõi EKS Node Autoscaler & Kafka Consumer Group Lag
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod get nodes -w
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai \
  exec deploy/maintai-kafka-kafka-exporter -- wget -qO- http://127.0.0.1:9404/metrics | grep "kafka_consumergroup_lag{"
```

---

## 4. Thực Hành Quan Sát Drift (`drift-worker` + Drift Modal UI)

1. Mở Simulator UI (`http://127.0.0.1:5174`) và chuyển kịch bản các máy (hoặc một nhóm máy) sang **`drift`**.
2. Chờ hệ thống thu thập tối thiểu `200` mẫu hợp lệ (`DRIFT_MINIMUM_SAMPLES=200`), sau đó tạo Job thủ công từ `CronJob/drift-worker` (mặc định `suspend: true`):

```bash
JOB="drift-manual-$(date +%s)"
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai \
  create job --from=cronjob/drift-worker "$JOB"

AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai \
  logs -f "job/$JOB" -c drift-worker
```

3. Kiểm tra báo cáo drift trên AWS S3 và mở **Drift Modal** trên Main UI (`https://app.chienqtdemodeploy.app`) để xem chỉ số PSI/KS từng feature:

```bash
AWS_PROFILE=maintai-paid aws s3 ls \
  s3://maintai-v13-prod-drift-805751387723-ap-southeast-2/drift-reports/ --recursive | tail -n 10
```

---

## 5. Thực Hành Model Rollout End-to-End (Train Offline -> S3 -> SQS -> Argo -> MLflow `@shadow` -> Champion)

### Bước 1 — Kiểm chứng split & chạy benchmark train offline tại local

Tuân thủ giao thức tại [`README.md`](../../ml-service/training/README.md) (chỉ dùng 6 feature allowlist, split seed `42`, fit trên tập train):

```bash
cd /home/chienqt/Dev/newBTL/MaintAI
.venv/bin/python ml-service/training/data_preparation/create_split.py --verify-only
.venv/bin/python ml-service/training/model/benchmark_candidates.py
```

### Bước 2 — Upload CSV + `.manifest.json` lên S3 Approved bucket để tự kích hoạt pipeline trên EKS

S3 bucket `maintai-v13-prod-datasets-805751387723-ap-southeast-2` đã cấu hình notification `datasets/approved/*.manifest.json` -> SQS `maintai-v13-prod-dataset-events` -> Argo Events Sensor -> Argo WorkflowTemplate `maintai-approved-dataset-training`.

```bash
BUCKET="maintai-v13-prod-datasets-805751387723-ap-southeast-2"
CSV_PATH="/home/chienqt/Dev/newBTL/Maint-infrastructure/local/.local/data/datasets/ai4i2020.csv"
TAG="practice-$(date +%Y%m%d%H%M%S)"
DS_KEY="datasets/${TAG}/ai4i2020.csv"
DS_SHA=$(sha256sum "$CSV_PATH" | awk '{print $1}')

DS_VID=$(AWS_PROFILE=maintai-paid aws s3api put-object \
  --region ap-southeast-2 \
  --bucket "$BUCKET" \
  --key "$DS_KEY" \
  --body "$CSV_PATH" \
  --query VersionId --output text)

cat > "/tmp/${TAG}.manifest.json" <<EOF
{
  "schema_version": "1.0.0",
  "dataset_version": "${TAG}",
  "model_version_prefix": "hgb-interactions",
  "dataset": {
    "bucket": "${BUCKET}",
    "key": "${DS_KEY}",
    "version_id": "${DS_VID}",
    "sha256": "${DS_SHA}"
  }
}
EOF

AWS_PROFILE=maintai-paid aws s3 cp "/tmp/${TAG}.manifest.json" \
  "s3://${BUCKET}/datasets/approved/${TAG}.manifest.json"
```

### Bước 3 — Theo dõi Argo Workflow, xem MLflow `@shadow` và Merge Shadow PR #1

```bash
# 1) Theo dõi Workflow (normalize -> prepare -> train -> save-result -> publish)
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n argo get workflows -w

# 2) Xem log chi tiết từng pod trong workflow khi cần
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n argo get pods --sort-by=.metadata.creationTimestamp

# 3) Port-forward MLflow UI -> http://127.0.0.1:15000 để xem experiment maintai-production-training & alias @shadow
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai \
  port-forward svc/mlflow 15000:5000
```

Khi bước `publish` hoàn tất, workflow tự mở **Shadow PR #1** trên `chiendz11/MaintAI-gitops` cập nhật `ml-service-shadow-config` và `ml-service-shadow-artifacts`:

```bash
gh pr list --repo chiendz11/MaintAI-gitops
# Review & merge Shadow PR #1, sau đó sync maintai-workloads để ml-service-shadow tải model mới:
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n argocd \
  patch app maintai-workloads --type merge \
  -p '{"operation":{"initiatedBy":{"username":"admin"},"sync":{"prune":true,"syncOptions":["ServerSideApply=true","RespectIgnoreDifferences=true"]}}}'
```

### Bước 4 — Promote Shadow lên Champion (Champion PR #2)

Sau khi kiểm chứng `ml-service-shadow` chạy ổn định, kích hoạt [`.github/workflows/promote-shadow.yml`](../../.github/workflows/promote-shadow.yml) để mở **Champion PR #2**:

```bash
gh workflow run promote-shadow.yml --repo chiendz11/MaintAI \
  -f gitops_repo=chiendz11/MaintAI-gitops \
  -f gitops_branch=main \
  -f environment=production \
  -f decommission_shadow=true \
  -f dry_run=false

gh run watch --repo chiendz11/MaintAI
```

Merge **Champion PR #2** trên `chiendz11/MaintAI-gitops` rồi sync `maintai-workloads`. Nhờ `configMapGenerator` có hash suffix, Kubernetes tự RollingUpdate `Deployment/ml-service` (và `CronJob/drift-worker` cho lần chạy kế tiếp) sang bundle Champion mới:

```bash
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n argocd \
  patch app maintai-workloads --type merge \
  -p '{"operation":{"initiatedBy":{"username":"admin"},"sync":{"prune":true,"syncOptions":["ServerSideApply=true","RespectIgnoreDifferences=true"]}}}'

AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai \
  rollout status deploy/ml-service --timeout=180s
```

---

## 6. Dọn Tài Nguyên Tiết Kiệm Chi Phí & Redeploy Lại Khi Cần

Khi dừng thực hành, **giữ lại** Hosted Zone Route 53 (`chienqtdemodeploy.app` để không phải cập nhật lại 4 Name Server trên Name.com), ACM Certificate và nền tảng 0-compute/chi phí cực thấp (`S3`, `ECR`, `Cognito`, `Secrets Manager`, `IAM`, `VPC` base); chỉ tắt Edge Simulator local và destroy các tài nguyên tính phí theo giờ (`argocd`, `EKS`, `EC2 nodes`, `RDS`, `ElastiCache`, `NAT Gateway`, `EIP`, `Interface VPC Endpoints`, `WAFv2`).

```bash
# 1) Dừng Edge Simulator local
docker rm -f maintai-aws-edge-sensor maintai-aws-simulator-ui

# 2) Xóa K8s Ingress / NLB / PVC trước khi phá cụm để không mồ côi ALB/NLB/EBS trên AWS
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai delete ingress --all --ignore-not-found=true
AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n maintai delete svc emqx-nlb --ignore-not-found=true
for ns in maintai argo argo-events monitoring; do
  AWS_PROFILE=maintai-paid kubectl --context maintai-paid-prod -n "$ns" delete pvc --all --ignore-not-found=true
done

# 3) Destroy Terraform argocd và targeted-destroy nhóm tài nguyên tính phí theo giờ trong terraform/platform
# (Xem chi tiết biến TF_VAR_cache_auth_token và danh sách -target trong workflow vận hành.)
```

Khi muốn dựng lại để thực hành ngày hôm sau, chỉ cần chạy lại `terraform apply` trong `terraform/platform` và `terraform/argocd`, đồng bộ secrets/DB bootstrap (`run_db_bootstrap.py`) và bật lại 2 container Edge Simulator là toàn bộ domain `https://app.chienqtdemodeploy.app` và `mqtt.chienqtdemodeploy.app` hoạt động ngay mà không cần đổi NS trên Name.com.
