-- 补齐 System 用户模型与基线建表已有的岗位字段，不改写历史迁移。
ALTER TABLE blade_user ADD COLUMN post_id varchar(255) NOT NULL DEFAULT '';
