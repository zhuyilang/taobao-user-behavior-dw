CREATE DATABASE IF NOT EXISTS dw_ads
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_0900_ai_ci;

USE dw_ads;

CREATE TABLE IF NOT EXISTS ads_daily_overview (
  dt DATE NOT NULL,
  day_name VARCHAR(8) NOT NULL,
  is_weekend BOOLEAN NOT NULL DEFAULT FALSE,
  pv BIGINT NOT NULL DEFAULT 0,
  uv BIGINT NOT NULL DEFAULT 0,
  pv_uv DECIMAL(18,4) NOT NULL DEFAULT 0,
  cart_events BIGINT NOT NULL DEFAULT 0,
  fav_events BIGINT NOT NULL DEFAULT 0,
  buy_events BIGINT NOT NULL DEFAULT 0,
  buyer_uv BIGINT NOT NULL DEFAULT 0,
  pv_to_cart_rate DECIMAL(18,8) NOT NULL DEFAULT 0,
  pv_to_fav_rate DECIMAL(18,8) NOT NULL DEFAULT 0,
  buyer_to_pv_rate DECIMAL(18,8) NOT NULL DEFAULT 0,
  page_view_uv BIGINT NOT NULL DEFAULT 0,
  cart_uv BIGINT NOT NULL DEFAULT 0,
  fav_uv BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (dt)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ads_category_report (
  dt DATE NOT NULL,
  category_id BIGINT NOT NULL,
  pv BIGINT NOT NULL DEFAULT 0,
  pv_uv BIGINT NOT NULL DEFAULT 0,
  cart_events BIGINT NOT NULL DEFAULT 0,
  cart_uv BIGINT NOT NULL DEFAULT 0,
  fav_events BIGINT NOT NULL DEFAULT 0,
  fav_uv BIGINT NOT NULL DEFAULT 0,
  buy_events BIGINT NOT NULL DEFAULT 0,
  buyer_uv BIGINT NOT NULL DEFAULT 0,
  buyer_to_pv_rate DECIMAL(18,8) NOT NULL DEFAULT 0,
  `rank` INT NOT NULL,
  PRIMARY KEY (dt, category_id),
  KEY idx_category_rank (dt, `rank`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ads_user_segment (
  user_id BIGINT NOT NULL,
  last_active_dt DATE NOT NULL,
  pv_events BIGINT NOT NULL DEFAULT 0,
  cart_events BIGINT NOT NULL DEFAULT 0,
  fav_events BIGINT NOT NULL DEFAULT 0,
  buy_events BIGINT NOT NULL DEFAULT 0,
  recency_days INT NOT NULL DEFAULT 0,
  segment VARCHAR(32) NOT NULL,
  PRIMARY KEY (user_id),
  KEY idx_segment (segment)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ads_user_retention (
  cohort_dt DATE NOT NULL,
  cohort_users BIGINT NOT NULL DEFAULT 0,
  next_day_users BIGINT NOT NULL DEFAULT 0,
  day2_users BIGINT NOT NULL DEFAULT 0,
  day3_users BIGINT NOT NULL DEFAULT 0,
  day4_users BIGINT NOT NULL DEFAULT 0,
  day5_users BIGINT NOT NULL DEFAULT 0,
  day6_users BIGINT NOT NULL DEFAULT 0,
  day7_users BIGINT NOT NULL DEFAULT 0,
  next_day_complete BOOLEAN NOT NULL DEFAULT FALSE,
  day3_complete BOOLEAN NOT NULL DEFAULT FALSE,
  day7_complete BOOLEAN NOT NULL DEFAULT FALSE,
  next_day_rate DECIMAL(18,8) NULL DEFAULT NULL,
  day2_rate DECIMAL(18,8) NULL DEFAULT NULL,
  day3_rate DECIMAL(18,8) NULL DEFAULT NULL,
  day4_rate DECIMAL(18,8) NULL DEFAULT NULL,
  day5_rate DECIMAL(18,8) NULL DEFAULT NULL,
  day6_rate DECIMAL(18,8) NULL DEFAULT NULL,
  day7_rate DECIMAL(18,8) NULL DEFAULT NULL,
  PRIMARY KEY (cohort_dt)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ads_retention_curve (
  cohort_label VARCHAR(32) NOT NULL,
  offset_day INT NOT NULL,
  day_label VARCHAR(16) NOT NULL,
  cohort_users BIGINT NOT NULL DEFAULT 0,
  retained_users BIGINT NOT NULL DEFAULT 0,
  retention_rate DECIMAL(18,8) NOT NULL DEFAULT 0,
  PRIMARY KEY (cohort_label, offset_day)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ads_item_rank (
  dt DATE NOT NULL,
  item_id BIGINT NOT NULL,
  category_id BIGINT NOT NULL,
  pv BIGINT NOT NULL DEFAULT 0,
  pv_uv BIGINT NOT NULL DEFAULT 0,
  buy_events BIGINT NOT NULL DEFAULT 0,
  buyer_uv BIGINT NOT NULL DEFAULT 0,
  `rank` INT NOT NULL,
  PRIMARY KEY (dt, item_id),
  KEY idx_item_rank (dt, `rank`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ads_hourly_heatmap (
  dt DATE NOT NULL,
  hr CHAR(2) NOT NULL,
  time_period VARCHAR(8) NOT NULL,
  pv BIGINT NOT NULL DEFAULT 0,
  uv BIGINT NOT NULL DEFAULT 0,
  cart_events BIGINT NOT NULL DEFAULT 0,
  fav_events BIGINT NOT NULL DEFAULT 0,
  buy_events BIGINT NOT NULL DEFAULT 0,
  buyer_uv BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (dt, hr)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ads_funnel_summary (
  funnel_step INT NOT NULL,
  behavior_type VARCHAR(16) NOT NULL,
  behavior_name VARCHAR(16) NOT NULL,
  event_count BIGINT NOT NULL DEFAULT 0,
  user_count BIGINT NOT NULL DEFAULT 0,
  conversion_from_pv DECIMAL(18,8) NOT NULL DEFAULT 0,
  PRIMARY KEY (funnel_step)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS dq_result (
  run_id VARCHAR(32) NOT NULL,
  layer VARCHAR(16) NOT NULL,
  check_name VARCHAR(128) NOT NULL,
  status VARCHAR(8) NOT NULL,
  expected VARCHAR(255) NULL,
  actual VARCHAR(255) NULL,
  checked_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (run_id, check_name),
  KEY idx_dq_status_time (status, checked_at)
) ENGINE=InnoDB;

CREATE OR REPLACE VIEW v_category_report AS
SELECT
  dt,
  category_id,
  CONCAT('品类 ', category_id) AS category_label,
  pv,
  pv_uv,
  cart_events,
  cart_uv,
  fav_events,
  fav_uv,
  buy_events,
  buyer_uv,
  buyer_to_pv_rate,
  `rank`
FROM ads_category_report;

CREATE OR REPLACE VIEW v_item_rank AS
SELECT
  dt,
  item_id,
  category_id,
  CONCAT('商品 ', item_id) AS item_label,
  pv,
  pv_uv,
  buy_events,
  buyer_uv,
  `rank`
FROM ads_item_rank;

CREATE OR REPLACE VIEW v_dq_result_latest AS
SELECT
  d.run_id,
  CASE d.layer
    WHEN 'ODS' THEN 'ODS（贴源层）'
    WHEN 'DWD' THEN 'DWD（明细星型层）'
    WHEN 'DWS' THEN 'DWS（主题汇总层）'
    WHEN 'ADS' THEN 'ADS（应用层）'
    ELSE d.layer
  END AS layer,
  CASE d.check_name
    WHEN 'ods_matches_source_rows' THEN 'ODS与源文件行数一致'
    WHEN 'dwd_null_keys' THEN 'DWD主键与代理键非空（0空值）'
    WHEN 'dwd_duplicate_business_keys' THEN 'DWD业务主键去重唯一（0重复）'
    WHEN 'dwd_unsupported_behavior' THEN 'DWD行为类型全部合法（0非法）'
    WHEN 'dwd_star_schema_orphan_fks' THEN 'DWD星型模型外键完整（0孤儿键）'
    WHEN 'dws_pv_matches_dwd_pv_events' THEN 'DWS与DWD浏览量（PV）精确对账'
    WHEN 'ads_daily_overview_has_rows' THEN 'ADS日经营总览表非空检查'
    WHEN 'ads_funnel_summary_has_rows' THEN 'ADS行为漏斗汇总表非空检查'
    ELSE d.check_name
  END AS check_name,
  CONCAT(
    CASE d.layer
      WHEN 'ODS' THEN 'ODS贴源层'
      WHEN 'DWD' THEN 'DWD星型层'
      WHEN 'DWS' THEN 'DWS汇总层'
      WHEN 'ADS' THEN 'ADS应用层'
      ELSE d.layer
    END,
    ' · ',
    CASE d.check_name
      WHEN 'ods_matches_source_rows' THEN CONCAT('源文件行数精确一致（', d.actual, '行）')
      WHEN 'dwd_null_keys' THEN '主键与代理键非空（0空值）'
      WHEN 'dwd_duplicate_business_keys' THEN '业务主键无重复（0重复）'
      WHEN 'dwd_unsupported_behavior' THEN '行为类型全部合法（0非法）'
      WHEN 'dwd_star_schema_orphan_fks' THEN '星型外键完整（0孤儿键）'
      WHEN 'dws_pv_matches_dwd_pv_events' THEN 'DWS与DWD浏览量精确对账'
      WHEN 'ads_daily_overview_has_rows' THEN 'ADS日经营总览非空'
      WHEN 'ads_funnel_summary_has_rows' THEN 'ADS行为漏斗汇总非空'
      ELSE d.check_name
    END
  ) AS dq_label,
  CASE d.status
    WHEN 'PASS' THEN '通过（PASS）'
    WHEN 'FAIL' THEN '失败（FAIL）'
    ELSE d.status
  END AS status,
  CASE d.status
    WHEN 'PASS' THEN 100
    ELSE 0
  END AS pass_score,
  d.expected,
  d.actual,
  d.checked_at
FROM dq_result d
INNER JOIN (
  SELECT run_id
  FROM dq_result
  ORDER BY checked_at DESC, run_id DESC
  LIMIT 1
) latest ON d.run_id = latest.run_id;
