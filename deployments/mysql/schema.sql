CREATE TABLE IF NOT EXISTS users (
  id BIGINT PRIMARY KEY,
  email VARCHAR(128) NOT NULL UNIQUE,
  role VARCHAR(32) NOT NULL DEFAULT 'user',
  password_hash VARCHAR(255) NOT NULL,
  nickname VARCHAR(64) NOT NULL,
  campus_id VARCHAR(64) NOT NULL,
  risk_status VARCHAR(32) NOT NULL DEFAULT 'normal',
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_users_campus (campus_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS user_profiles (
  user_id BIGINT PRIMARY KEY,
  avatar_url VARCHAR(512) NOT NULL DEFAULT '',
  bio VARCHAR(512) NOT NULL DEFAULT '',
  interest_categories JSON NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS user_credit_scores (
  user_id BIGINT PRIMARY KEY,
  score INT NOT NULL DEFAULT 100,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS user_risk_records (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  user_id BIGINT NOT NULL,
  event_id VARCHAR(64) NOT NULL,
  delta INT NOT NULL,
  reason VARCHAR(128) NOT NULL,
  created_at DATETIME NOT NULL,
  UNIQUE KEY uk_credit_event (event_id),
  KEY idx_risk_user_created (user_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS items (
  id BIGINT PRIMARY KEY,
  seller_id BIGINT NOT NULL,
  campus_id VARCHAR(64) NOT NULL,
  category_id VARCHAR(64) NOT NULL,
  title VARCHAR(128) NOT NULL,
  description TEXT NOT NULL,
  price_cent BIGINT NOT NULL,
  status VARCHAR(32) NOT NULL,
  version BIGINT NOT NULL DEFAULT 1,
  hot_score DOUBLE NOT NULL DEFAULT 0,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_items_status_campus_category_created (status, campus_id, category_id, created_at),
  KEY idx_items_seller_status (seller_id, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS item_images (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  item_id BIGINT NOT NULL,
  image_url VARCHAR(512) NOT NULL,
  sort_no INT NOT NULL DEFAULT 0,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_item_images_item (item_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS item_tags (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  item_id BIGINT NOT NULL,
  tag VARCHAR(64) NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_item_tags_item (item_id),
  KEY idx_item_tags_tag (tag)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS item_status_logs (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  item_id BIGINT NOT NULL,
  from_status VARCHAR(32) NOT NULL,
  to_status VARCHAR(32) NOT NULL,
  operator_id BIGINT NOT NULL DEFAULT 0,
  created_at DATETIME NOT NULL,
  KEY idx_item_status_logs_item_created (item_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS report_records (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  request_id VARCHAR(128) NULL,
  reporter_id BIGINT NOT NULL,
  target_type VARCHAR(32) NOT NULL,
  target_id BIGINT NOT NULL,
  reason VARCHAR(255) NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'pending',
  handler_id BIGINT NOT NULL DEFAULT 0,
  handle_note VARCHAR(512) NOT NULL DEFAULT '',
  created_at DATETIME NOT NULL,
  handled_at DATETIME NULL,
  UNIQUE KEY uk_report_request (request_id),
  KEY idx_report_status_created (status, created_at),
  KEY idx_report_target (target_type, target_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS purchase_requests (
  id BIGINT PRIMARY KEY,
  buyer_id BIGINT NOT NULL,
  campus_id VARCHAR(64) NOT NULL,
  category_id VARCHAR(64) NOT NULL,
  title VARCHAR(128) NOT NULL,
  description TEXT NOT NULL,
  expected_price_cent BIGINT NOT NULL,
  tags JSON NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_purchase_campus_category_created (campus_id, category_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS feed_behavior_events (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  event_id VARCHAR(64) NOT NULL,
  user_id BIGINT NOT NULL,
  feed_item_id BIGINT NOT NULL,
  item_id BIGINT NOT NULL,
  event_type VARCHAR(32) NOT NULL,
  created_at DATETIME NOT NULL,
  UNIQUE KEY uk_feed_behavior_event (event_id),
  KEY idx_feed_behavior_user_type_created (user_id, event_type, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS user_feed_exposures (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  user_id BIGINT NOT NULL,
  feed_item_id BIGINT NOT NULL,
  created_at DATETIME NOT NULL,
  UNIQUE KEY uk_user_feed_exposure (user_id, feed_item_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS trade_orders (
  id BIGINT PRIMARY KEY,
  item_id BIGINT NOT NULL,
  buyer_id BIGINT NOT NULL,
  seller_id BIGINT NOT NULL,
  status VARCHAR(32) NOT NULL,
  accepted_price_cent BIGINT NOT NULL DEFAULT 0,
  version BIGINT NOT NULL DEFAULT 1,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_trade_buyer_status_created (buyer_id, status, created_at),
  KEY idx_trade_seller_status_created (seller_id, status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS offer_records (
  id BIGINT PRIMARY KEY,
  trade_id BIGINT NOT NULL,
  operator_id BIGINT NOT NULL,
  price_cent BIGINT NOT NULL,
  created_at DATETIME NOT NULL,
  KEY idx_offer_trade_created (trade_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS appointments (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  trade_id BIGINT NOT NULL,
  location VARCHAR(255) NOT NULL,
  meet_at DATETIME NOT NULL,
  buyer_confirmed TINYINT NOT NULL DEFAULT 0,
  seller_confirmed TINYINT NOT NULL DEFAULT 0,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  UNIQUE KEY uk_appointments_trade (trade_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS trade_status_logs (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  trade_id BIGINT NOT NULL,
  from_status VARCHAR(32) NOT NULL,
  to_status VARCHAR(32) NOT NULL,
  operator_id BIGINT NOT NULL DEFAULT 0,
  created_at DATETIME NOT NULL,
  KEY idx_trade_status_logs_trade_created (trade_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS outbox_events (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  event_id VARCHAR(64) NOT NULL,
  topic VARCHAR(64) NOT NULL,
  event_type VARCHAR(64) NOT NULL,
  biz_id BIGINT NOT NULL,
  user_id BIGINT NOT NULL,
  payload JSON NOT NULL,
  trace_id VARCHAR(64) NOT NULL DEFAULT '',
  status VARCHAR(32) NOT NULL DEFAULT 'pending',
  attempt_count INT NOT NULL DEFAULT 0,
  next_retry_at DATETIME NOT NULL,
  locked_by VARCHAR(128) NOT NULL DEFAULT '',
  locked_until DATETIME NULL,
  last_error VARCHAR(512) NOT NULL DEFAULT '',
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  UNIQUE KEY uk_outbox_event (event_id),
  KEY idx_outbox_status_retry_created (status, next_retry_at, created_at),
  KEY idx_outbox_lock (locked_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS idempotent_requests (
  request_id VARCHAR(128) PRIMARY KEY,
  biz_type VARCHAR(32) NOT NULL,
  biz_id BIGINT NOT NULL,
  created_at DATETIME NOT NULL,
  KEY idx_idempotent_biz (biz_type, biz_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS consumed_events (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  event_id VARCHAR(64) NOT NULL,
  topic VARCHAR(64) NOT NULL,
  consumer_group VARCHAR(128) NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'processing',
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  UNIQUE KEY uk_consumed_event_group (event_id, consumer_group),
  KEY idx_consumed_group_status (consumer_group, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS dead_letter_events (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  topic VARCHAR(64) NOT NULL,
  consumer_group VARCHAR(128) NOT NULL,
  message_key VARCHAR(128) NOT NULL DEFAULT '',
  payload LONGTEXT NOT NULL,
  error VARCHAR(512) NOT NULL,
  created_at DATETIME NOT NULL,
  KEY idx_dead_letter_topic_created (topic, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS admin_operation_logs (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  admin_id BIGINT NOT NULL,
  operation VARCHAR(64) NOT NULL,
  target_type VARCHAR(32) NOT NULL,
  target_id BIGINT NOT NULL,
  reason VARCHAR(512) NOT NULL DEFAULT '',
  created_at DATETIME NOT NULL,
  KEY idx_admin_operation_created (admin_id, created_at),
  KEY idx_admin_target_created (target_type, target_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
