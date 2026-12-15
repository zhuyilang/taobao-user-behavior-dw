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

CREATE OR REPLACE VIEW v_dq_result_latest AS
SELECT
  d.run_id,
  d.layer,
  d.check_name,
  d.status,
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
