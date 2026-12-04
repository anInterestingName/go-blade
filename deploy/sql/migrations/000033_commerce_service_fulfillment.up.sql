-- 业务服务交付与商城持久任务。既有 CARD 和 FILE 约束保持兼容。
ALTER TABLE blade_commerce_product
  DROP CHECK ck_c_product_1,
  ADD CONSTRAINT ck_c_product_1 CHECK (delivery_type IN ('CARD','FILE','SERVICE'));

ALTER TABLE blade_commerce_order_item
  DROP CHECK ck_c_order_item_1,
  DROP CHECK ck_c_order_item_6,
  ADD CONSTRAINT ck_c_order_item_1 CHECK (delivery_type IN ('CARD','FILE','SERVICE')),
  ADD CONSTRAINT ck_c_order_item_6 CHECK ((delivery_type IN ('CARD','SERVICE') AND product_asset_id IS NULL AND asset_display_name IS NULL) OR (delivery_type = 'FILE' AND quantity = 1 AND product_asset_id IS NOT NULL AND asset_display_name IS NOT NULL));

CREATE TABLE `blade_commerce_service_binding` (
  `sku_id` bigint NOT NULL,
  `provider_code` varchar(32) COLLATE utf8mb4_bin NOT NULL,
  `version_id` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `display_json` json NOT NULL,
  `tenant_id` varchar(12) NOT NULL,
  `create_user` bigint NOT NULL,
  `create_time` datetime(3) NOT NULL,
  `update_user` bigint NOT NULL,
  `update_time` datetime(3) NOT NULL,
  PRIMARY KEY (`tenant_id`,`sku_id`),
  CONSTRAINT `fk_c_service_binding_1` FOREIGN KEY (`tenant_id`,`sku_id`) REFERENCES `blade_commerce_sku` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE `blade_commerce_fulfillment_task` (
  `id` bigint NOT NULL,
  `order_id` bigint NOT NULL,
  `buyer_id` bigint NOT NULL,
  `provider_code` varchar(32) COLLATE utf8mb4_bin NOT NULL,
  `version_id` varchar(128) COLLATE utf8mb4_bin NOT NULL,
  `quantity` int NOT NULL,
  `display_json` json NOT NULL,
  `state` smallint NOT NULL DEFAULT 0,
  `resource_id` varchar(128) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `failure_code` varchar(64) COLLATE utf8mb4_bin NOT NULL DEFAULT '',
  `next_attempt` datetime(3) NULL,
  `lease_token` bigint NOT NULL DEFAULT 0,
  `tenant_id` varchar(12) NOT NULL,
  `create_time` datetime(3) NOT NULL,
  `update_time` datetime(3) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_c_fulfillment_order` (`tenant_id`,`order_id`),
  KEY `idx_c_fulfillment_due` (`tenant_id`,`next_attempt`,`id`),
  CONSTRAINT `ck_c_fulfillment_state` CHECK (state BETWEEN 0 AND 4),
  CONSTRAINT `ck_c_fulfillment_quantity` CHECK (quantity BETWEEN 1 AND 100),
  CONSTRAINT `fk_c_fulfillment_order` FOREIGN KEY (`tenant_id`,`order_id`) REFERENCES `blade_commerce_order` (`tenant_id`,`id`) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
