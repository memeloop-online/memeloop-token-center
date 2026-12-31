# 语义版本与精确回退

正式版本使用 `MAJOR.MINOR.PATCH`，Git 标签为 `vMAJOR.MINOR.PATCH`。不兼容变更升级主版本，兼容功能升级次版本，兼容修复升级补丁版本。以 Cargo 包版本为准，同步锁文件、Web 与 SDK、OpenAPI、Helm 版本及默认镜像标签。按 [模板](template.md) 在版本提交内准备双语说明。CI 会校验版本一致性。

正式版本的候选标签为 `vMAJOR.MINOR.PATCH-rc.N`，其中 `N` 是从 `1` 开始递增的正整数，每个候选使用新标签。候选复用正式版本的双语说明 `docs/releases/vMAJOR.MINOR.PATCH.md` 和现有构建、校验与附件生成链路；GitHub Release 标记为预发布并明确不设为 latest，使正式版本保持 latest。

冻结候选并完成验收后，发布负责人仅对已核准的完整提交创建新标签。不得移动或复用历史标签。标签触发 CI 构建、签验和发布；同一提交重新构建的摘要可能变化，正式产物仍须单独核验。GitHub Release 的 `release-identity.json` 将版本、标签、提交和两个镜像引用绑定在一起。

## 按版本取证

从完整仓库中选择已发布的目标标签，在新的目录中下载对应附件：

```bash
set -euo pipefail
tag=v1.0.0
revision=$(git rev-parse "refs/tags/$tag^{commit}")
assets=$(mktemp -d)
gh release download "$tag" --dir "$assets" --pattern SHA256SUMS \
  --pattern release-identity.json --pattern ghcr-release-manifest.json
node scripts/ci/resolve-rollback-images.ts "$assets" "$tag" "$revision"
```

核对批准的仓库和发布签名。旧版缺少附件时，使用留存的已验签部署记录；无法确认摘要时暂停回退。不要用当前标签解析结果或重建镜像代替原始摘要。

## 恢复与核验

1. 上线前在私有记录中保存各角色实际运行的版本、镜像索引与平台摘要、Helm 修订、配置和恢复检查位置。现场恢复优先使用该环境上线前的实际记录，不能假设上一正式版本就是回退目标。
2. 检查数据库迁移、归档任务和插件兼容性。按 `scripts/deploy/archive-budget-rollout.ts` 的检查结果决定是否保留当前 worker。应用回退不自动回退数据库。
3. 使用对应提交的 Chart 和经审查的环境配置。将服务摘要写入 `image.digest`，逐一检查 `roles.<role>.image` 覆盖项；启用安装器时同步核对 `plugins.ociInstaller.image.digest`。镜像经过镜像仓库同步时，核验目标索引与平台摘要。先检查渲染结果，再按授权部署。
4. 对照每个角色实际运行的平台摘要，确认就绪探针、请求交付、结算与归档恢复。任何一项证据缺失时，保留待核验状态。

### 请求归档凭据：178 → 179

1. 先备好支持 179 的所有角色和回退镜像。新二进制可识别完整的 178 目录，但常规就绪检查要求迁移齐全，不能以识别成功代替就绪。旧二进制重启时无法校验 179 账本。迁移前先确认可用容量与重启安排。
2. 由独立迁移进程执行 `migrate`。179 仅在 `request_record_locators` 增加可空的 `request_bound_receipt`，无默认值、无回填。确认 Gateway、Worker 和独立投影进程有该列的更新权限。已启动的进程固定原版本，迁移后须以新进程重新校验。
3. 先切换所有 Worker、独立投影及恢复消费者，确认旧进程退出，再放行新版 Gateway。合并角色部署需隔离旧消费者后再接流量。旧 Gateway 的新增记录仍为 `NULL`，不推断历史是否已发布。旧 Worker 可能抢先换成 CAS 指针却不接管 `pending`，使新版 Gateway 无法再发布请求侧事件；不可保留这类旧 Worker。
4. `accepted` 表示已直接发布或已持久化延期信封，不等于下游已收到。回退也须保留能识别 179 并处理新义务的消费者；不要删列、改账本或按 `NULL` 批量补发。
