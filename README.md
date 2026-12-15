# 淘宝用户行为数仓系统的设计与实现

本项目围绕阿里巴巴天池公开的淘宝用户行为真实数据集（`UserBehavior.csv`），采用 **Kimball 维度建模（星型模型）** 与 **ODS-DWD-DWS-ADS 四层数据加工架构**，构建全链路离线数据仓库。底层使用 HDFS + Hive Metastore + Spark 进行存储与批处理计算，应用层（ADS）结果同步至 MySQL，最终由 Apache Superset 连接 MySQL ADS 层进行多维可视化分析。

> 原始数据集需从阿里云天池按许可下载后放入 `data/raw/UserBehavior.csv`；项目不包含任何人为构造的虚假业务数据。

## 技术架构

```text
真实 CSV (UserBehavior.csv)
   │
   ▼
HDFS (/data/raw) ──► Spark ODS (ods_user_behavior_log)
                        │
                        ▼
                     Spark DWD (星型模型：6张一致性维度表 + dwd_fact_user_behavior)
                        │
                        ▼
                     Spark DWS (主题汇总：流量/漏斗/品类/商品/时段/用户/留存)
                        │
                        ▼
                     Spark ADS (ads_* 指标表) ──► MySQL (dw_ads) ──► Superset 多维看板
```

核心组件全部由 Docker Compose 编排管理：
- **HDFS (NameNode + DataNode)**：分布式存储原始数据与数仓分层 Parquet 文件
- **Hive Metastore + PostgreSQL**：统一元数据管理（`ods`、`dwd`、`dws`、`ads` 四个库）
- **Spark 3.5**：执行 ODS 贴源加载、DWD 星型模型构建、DWS 主题汇总、ADS 发布及数据质量稽核
- **MySQL 8.0**：承载面向前端展示的 ADS 层数据集市与数据质量稽核结果
- **Apache Superset 3.1**：连接 MySQL `dw_ads` 进行多维分析与大屏可视化

## 环境准备与启动

1. 在项目根目录复制环境变量模板并按需修改密码：

```bash
cp .env.example .env
```

2. 下载 Spark 所需的 MySQL JDBC 驱动：

```bash
bash scripts/download_jars.sh
```

3. 构建并启动所有离线数仓容器：

```bash
docker compose build
docker compose up -d
docker compose ps
```

4. 初始化 HDFS 目录与 Hive 四层数据库：

```bash
bash scripts/init_layers.sh
docker exec dw-namenode hdfs dfs -ls /warehouse
docker exec dw-spark /opt/bitnami/spark/bin/spark-sql -e "SHOW DATABASES;"
```

服务端口：
- Superset BI 中文看板：`http://localhost:8088`（初始账号密码见 `.env` 中的 `SUPERSET_ADMIN_USERNAME` / `SUPERSET_ADMIN_PASSWORD`）
- Web 数据导入与离线加工中心：`http://localhost:8090`（支持上传 CSV 文件导入、在线表单新增用户行为记录、一键触发 Spark 全链路加工与 HDFS 文件管理）
- HDFS Web UI：`http://localhost:9870`

## 数据准备与批处理运行

1. 校验本地原始数据并截取前 1000 万行真实记录上传至 HDFS（开发与演示推荐规模，不改变记录真实性）：

```bash
python3 scripts/validate_source.py data/raw/UserBehavior.csv --limit 100000
head -n 10000000 data/raw/UserBehavior.csv > data/raw/UserBehavior_10m.csv
docker exec dw-namenode hdfs dfs -put -f /data/input/UserBehavior_10m.csv /data/raw/
```

2. 一键运行全链路离线批处理（ODS → DWD 星型模型 → DWS → ADS → DQ 质量稽核）：

```bash
INPUT=hdfs://namenode:9000/data/raw/UserBehavior_10m.csv bash scripts/run_batch.sh
```

3. 验证 Hive 分层表与 MySQL ADS 结果：

```bash
docker exec dw-spark /opt/bitnami/spark/bin/spark-sql -e "
SHOW TABLES IN ods;
SHOW TABLES IN dwd;
SHOW TABLES IN dws;
SHOW TABLES IN ads;
"
docker exec dw-mysql mysql -udw -pdw123456 dw_ads -e "
SELECT dt, day_name, pv, uv, buyer_uv, buyer_to_pv_rate FROM ads_daily_overview ORDER BY dt;
SELECT * FROM dq_result ORDER BY checked_at, layer, check_name;
"
```

## Superset 可视化看板

运行一键脚本自动在 Superset 中注册 `taobao_dw_ads` MySQL 数据源、全部 ADS 数据集与可视化视图，并生成 **9 张纯图形化核心图表（0 表格）与 4 项 OLAP 原生交互筛选器** 的《淘宝用户行为数仓多维分析看板（ADS 应用层）》：

```bash
bash scripts/init_superset.sh
```

登录 `http://localhost:8088`（默认账号密码 `admin` / `admin`），直接访问看板 `http://localhost:8088/superset/dashboard/taobao-dw-ads-overview/`，即可查看并演示以下 **ADS 层** 可视化图表：
- `ads_daily_overview`：每日流量趋势双轴图（PV 蓝柱 + UV 橙线）
- `ads_funnel_summary`：全周期各行为触达用户规模漏斗图（加购/收藏并行）
- `ads_hourly_heatmap`：24 小时分时段流量分布图（昼夜光影色彩映射）
- `ads_user_segment`：用户行为价值分层环形图
- `ads_retention_curve`：1~7 日用户留存率完整走势折线图 & 群组（Cohort）1~7 日二维留存热力图
- `v_category_report`：热门品类前15（Top15）水平排行柱状图（支持日期筛选）
- `v_item_rank`：热门商品前15（Top15）水平排行柱状图（支持日期筛选）
- `v_dq_result_latest`：全链路数据质量稽核达标图（8 项 100% 绿色达标条）

## 静态检查与单元测试

```bash
python3 -m unittest discover -s tests -v
python3 -m compileall -q spark scripts tests superset
```

## 目录结构

```text
conf/                 Hadoop/Hive 配置文件
data/raw/             存放下载的真实 UserBehavior.csv（不提交至 Git）
docker/               Hive Metastore、Spark、Superset 镜像构建文件
docs/                 数仓架构与建模设计文档
mysql/init/           MySQL ADS 层表结构与 DQ 稽核表 DDL
scripts/              Jar 下载、分层初始化、全链路批处理、Superset 初始化、数据校验脚本
spark/                Spark ODS/DWD/DWS/ADS 与 DQ 作业及维度定义
superset/             Superset 配置与数据集自动注册脚本
tests/                单元测试
```
