# 淘宝用户行为数仓系统的设计与实现 — 架构与建模说明

## 1. 逻辑设计与数据分层的关系

本项目遵循 **Kimball 维度建模理论（《The Data Warehouse Toolkit》）** 与 **阿里巴巴《大数据之路》数据分层实践**：

- **逻辑模型（星型模型 Star Schema）**：以用户行为业务过程为核心构建中心事务事实表（`dwd.dwd_fact_user_behavior`），通过代理键（Surrogate Key，`*_sk`）关联 6 张一致性维度表（`dim_date`、`dim_time_hour`、`dim_user`、`dim_item`、`dim_category`、`dim_behavior`），保持规范的星型拓扑结构。
- **数据加工分层（ODS → DWD → DWS → ADS）**：四层架构不是逻辑数据结构本身，而是**数据加工与汇总复用链条**——从贴源原始数据（ODS）出发，经过清洗去重与维度建模（DWD），按分析主题逐层轻度汇总形成可复用宽表/指标表（DWS），最终面向前端报表与多维分析输出应用数据集市（ADS，同步至 MySQL 供 Superset 消费）。

## 2. 业务过程与总线矩阵

| 业务过程 | 粒度 | 日期 (`dim_date`) | 时段 (`dim_time_hour`) | 用户 (`dim_user`) | 商品 (`dim_item`) | 品类 (`dim_category`) | 行为 (`dim_behavior`) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 用户行为事件（全量） | 单次去重用户行为事件 | 是 | 是 | 是 | 是 | 是 | 是 |
| 商品浏览（PV） | 单次浏览事件 | 是 | 是 | 是 | 是 | 是 | 浏览 (`pv`) |
| 加购 / 收藏 / 购买 | 单次对应行为事件 | 是 | 是 | 是 | 是 | 是 | 对应行为 |

> 说明：阿里天池公开数据集 `UserBehavior.csv` 仅包含 `user_id, item_id, category_id, behavior_type, timestamp` 五列，不包含订单金额、商品价格、渠道、地域或用户人口属性，因此本数仓不编造或推导这些字段。

## 3. 星型模型与四层表清单

| 分层 | 表名 | 粒度 / 角色 | 说明 |
| --- | --- | --- | --- |
| **ODS** | `ods.ods_user_behavior_log` | 一条原始 CSV 记录 | 贴源保留原始字段、事件时间、入仓时间、批次标识，按 `dt, hr` 分区 |
| **DWD (Dim)** | `dwd.dim_date` | 一个自然日 (`date_sk`) | 含年/季/月/周、星期几 (`day_name`)、是否周末 (`is_weekend`) |
| **DWD (Dim)** | `dwd.dim_time_hour` | 一个小时 (`hour_sk`: 0~23) | 含小时编码 (`hr`) 与业务时段划分 (`time_period`: 凌晨/上午/中午/下午/晚上) |
| **DWD (Dim)** | `dwd.dim_behavior` | 一种行为 (`behavior_sk`: 1~4) | `pv`/`cart`/`fav`/`buy`、中文名称与漏斗步骤 (`funnel_step`) |
| **DWD (Dim)** | `dwd.dim_category` | 一个商品品类 (`category_sk`) | 含该品类下商品数 (`item_count`) |
| **DWD (Dim)** | `dwd.dim_item` | 一个商品 (`item_sk`) | 关联所属品类代理键 (`category_sk`) |
| **DWD (Dim)** | `dwd.dim_user` | 一个用户 (`user_sk`) | 含首次活跃日 (`first_active_dt`)、末次活跃日、活跃天数 (`active_days`) |
| **DWD (Fact)** | `dwd.dwd_fact_user_behavior` | 单次去重行为事件 | 事务事实表，含 6 个维度代理键 + 退化自然键 + 可加度量 `event_cnt=1` |
| **DWS** | `dws.dws_traffic_1d` | 日期 | 关联 `dim_date`，统计日 PV、UV、PV/UV、各行为次数与购买 UV |
| **DWS** | `dws.dws_funnel_1d` | 日期 | 日浏览/加购/收藏/购买 UV 及各环节转化率 |
| **DWS** | `dws.dws_category_1d` | 日期 × 品类 | 品类日流量与购买转化指标 |
| **DWS** | `dws.dws_item_1d` | 日期 × 商品 | 商品日流量与购买指标 |
| **DWS** | `dws.dws_traffic_hourly` | 日期 × 小时 | 关联 `dim_time_hour`，按时段统计流量与转化 |
| **DWS** | `dws.dws_user_1d` | 日期 × 用户 | 用户每日行为频次汇总，供留存与分层复用 |
| **DWS** | `dws.dws_user_retention` | 首次活跃日 (`cohort_dt`) | 复用 `dim_user` 与 `dws_user_1d` 计算次日、3 日、7 日留存 |
| **ADS** | `ads_daily_overview` | 日期 | 每日经营总览（同步 MySQL） |
| **ADS** | `ads_category_report` | 日期 × Top20 品类 | 每日热门品类榜（同步 MySQL） |
| **ADS** | `ads_item_rank` | 日期 × Top20 商品 | 每日热门商品榜（同步 MySQL） |
| **ADS** | `ads_hourly_heatmap` | 日期 × 小时 | 24 小时活跃热力图（同步 MySQL） |
| **ADS** | `ads_user_retention` | 首次活跃日 | Cohort 1~7 日倒三角留存矩阵表（同步 MySQL） |
| **ADS** | `ads_retention_curve` | 群组 × 偏移天数 (1~7) | 1~7 日留存曲线宽表（含单群组与整体加权均值，同步 MySQL） |
| **ADS** | `ads_user_segment` | 用户 | 基于活跃时间与行为意向的用户价值分层（同步 MySQL） |
| **ADS** | `ads_funnel_summary` | 行为环节 | 全周期四步行为漏斗汇总（同步 MySQL） |

## 4. KPI 口径定义

| 指标 | 口径定义 |
| --- | --- |
| PV | `behavior_type = 'pv'` 的浏览事件次数 |
| UV | 指定周期内至少发生一次 `pv` 的去重用户数 |
| PV/UV | `PV / UV`（UV 为 0 时返回 0） |
| 加购/收藏/购买事件数 | 对应行为类型的事件数 |
| 购买转化率 | 购买用户数 (`buyer_uv`) / 浏览用户数 (`page_view_uv`) |
| 1~7 日留存率 | 首次活跃 `cohort` 中，在首日后精确第 1~7 日再次活跃的用户占比；未满观测窗口的留存率置为 `NULL` 形成经典倒三角留存矩阵，并汇总输出第 1~7 日完整加权留存曲线 |
| 商品 / 品类排名 | 按日内浏览事件 PV 降序排列，ID 升序打破并列 |

## 5. 数据质量与限制

1. **时间戳清洗**：公开数据集官方有效时间为 `2017-11-25` 至 `2017-12-03`（`Asia/Shanghai`），DWD 构建默认过滤超出该范围的异常脏时间戳（可通过 `--disable-date-filter` 关闭）。
2. **全链路质量稽核 (`spark/dq_check.py`)**：自动校验 ODS 与源文件行数一致性、DWD 代理键与自然键非空、业务主键去重唯一性、合法行为类型、**星型模型外键引用完整性（0 孤儿外键）**、DWS 与 DWD PV 总数一致性以及 ADS 表非空，结果落库 Hive `ads.ads_dq_result` 与 MySQL `dq_result`（并提供 `v_dq_result_latest` 视图供看板仅展示最新批次）。
