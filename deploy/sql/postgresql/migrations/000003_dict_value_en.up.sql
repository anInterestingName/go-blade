ALTER TABLE blade_dict ADD COLUMN IF NOT EXISTS dict_value_en VARCHAR(255) COLLATE blade_ci_ai NOT NULL DEFAULT '';
COMMENT ON COLUMN blade_dict.dict_value_en IS '字典英文显示值，空值时使用原显示值';

-- 仅回填原种子记录，保留存量自定义字典和已填入的英文值。
UPDATE blade_dict AS dict
SET dict_value_en = seed.label
FROM (VALUES
    (1123598814738675100, 'sex', '-1', 'Gender'),
    (1123598814738675101, 'sex', '1', 'Male'),
    (1123598814738675102, 'sex', '2', 'Female'),
    (1123598814738675103, 'sex', '3', 'Unknown'),
    (1123598814738675200, 'notice', '-1', 'Notice Type'),
    (1123598814738675201, 'notice', '1', 'Announcement'),
    (1123598814738675202, 'notice', '2', 'Circular'),
    (1123598814738675203, 'notice', '3', 'Maintenance'),
    (1123598814738675300, 'user_status', '-1', 'User Status'),
    (1123598814738675301, 'user_status', '1', 'Active'),
    (1123598814738675302, 'user_status', '2', 'Frozen'),
    (1123598814738675400, 'post_category', '-1', 'Position Type'),
    (1123598814738675401, 'post_category', '1', 'Executive'),
    (1123598814738675402, 'post_category', '2', 'Middle Management'),
    (1123598814738675403, 'post_category', '3', 'Staff'),
    (1123598814738675404, 'post_category', '4', 'Other'),
    (1123598814738675500, 'data_scope_type', '-1', 'Data Scope Type'),
    (1123598814738675501, 'data_scope_type', '1', 'All Data'),
    (1123598814738675502, 'data_scope_type', '2', 'Custom Dept'),
    (1123598814738675503, 'data_scope_type', '3', 'Current Dept'),
    (1123598814738675504, 'data_scope_type', '4', 'Current & Sub Dept'),
    (1123598814738675505, 'data_scope_type', '5', 'Self Only'),
    (1123598814738675600, 'region', '-1', 'Region Level'),
    (1123598814738675601, 'region', '1', 'Province'),
    (1123598814738675602, 'region', '2', 'City'),
    (1123598814738675603, 'region', '3', 'District'),
    (1123598814738675604, 'region', '4', 'Township')
) AS seed(id, code, dict_key, label)
WHERE dict.id = seed.id AND dict.code = seed.code AND dict.dict_key = seed.dict_key
  AND dict.is_deleted = 0 AND dict.dict_value_en = '';
