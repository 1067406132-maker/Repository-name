# A股五策略合一量化复盘与每日选股看板

部署地址：`https://1067406132-maker.github.io`

## 目录结构
- `index.html`：前端零依赖单文件看板，自动读取 `data/daily_signals.json`
- `run_daily.py`：盘后自动选股引擎（HPB v2.0 / LSR10-ACM-20cm / NLR800 v1.0 / 东财突破回踩 K=1 / V6T5 池2B）
- `data/daily_signals.json`：每日盘后生成的最新选股信号与大盘风控状态
- `.github/workflows/daily_update.yml`：GitHub Actions 定时任务（北京时间 15:20 主触发 + 16:00 兜底触发，支持手动触发）
- `requirements.txt`：Python 依赖清单

## 更新部署步骤
1. 将压缩包内所有文件解压并覆盖上传到 `1067406132-maker.github.io` 仓库根目录。
2. 确认仓库 **Settings → Actions → General → Workflow permissions** 已勾选 **Read and write permissions**。
3. 确认仓库 **Settings → Pages** 已开启（Source 选 `Deploy from a branch`，Branch 选 `main` / `/ (root)`）。
4. 进入仓库 **Actions** 页面 → 选中 `Daily A-Share Quant Signal Update` → 点击 **Run workflow** 手动测试一次即可。
