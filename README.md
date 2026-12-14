# A股每日复盘与量化选股看板

自动化的静态量化看板，每个交易日收盘后（北京时间 15:20）由 GitHub Actions 自动拉取最新行情并更新网页数据。

## 包含模块
1. **每日收盘复盘**：7 大核心宽基指数（上证、深证、创业板、科创50、沪深300、上证50、北证50）日/5日/20日涨跌、MA20/MA60 站位与成交额量比。
2. **大盘广度风控开关**：中证800 ∩ 20cm 池内 `C > MA60` 占比与 5 日均值趋势图（35% 开仓线 / 25% 熔断线）及龙头 ETF 广度状态。
3. **三大策略每日选股**：
   - **HPB v2.0 高赔率突破**（中证800 ∩ 20cm，K=3，RS20 排序，含 `WAVE_FIRST` 过滤明细与今日破 MA20 卖点预警）
   - **V4_SA 均线多头突破**（中证800 ∩ 20cm，S/A 评级 + ATR% 升序）
   - **ETF V6D2.3 龙头波段**（核心龙头 ETF 池，K=3，RS20 排序 + 强势榜）

## 部署步骤（只需配置一次）
1. 将本压缩包解压后的所有文件（包含 `.github` 隐藏文件夹）上传至你的 GitHub 公开仓库根目录。
2. 开启网页：进入仓库 **Settings → Pages**，Branch 选择 `main` + `/ (root)`，点击 **Save**。
3. 开启自动写入权限：进入 **Settings → Actions → General**，在 **Workflow permissions** 勾选 **Read and write permissions** 并保存。
4. 手动试跑一次：进入 **Actions → Daily A-Share Review & Screener → Run workflow**，等待约 1 分钟后刷新你的 GitHub Pages 网址即可。
