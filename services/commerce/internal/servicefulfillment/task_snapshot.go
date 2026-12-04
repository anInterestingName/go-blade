// Package servicefulfillment 管理业务服务的持久任务、重投与结果核对。
package servicefulfillment

import "encoding/json"

const purchaseTermsField = "purchase_terms"
const productIDField = "product_id"
const renewedExpiryField = "renewed_expires_at"

func withTaskSnapshotField(raw, key string, value any) (string, error) {
	fields := make(map[string]json.RawMessage)
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return "", err
	}
	if fields == nil {
		fields = make(map[string]json.RawMessage)
	}
	field, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	fields[key] = field
	updated, err := json.Marshal(fields)
	return string(updated), err
}

func readTaskSnapshotField(raw, key string, dst any) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return err
	}
	if field, exists := fields[key]; exists {
		return json.Unmarshal(field, dst)
	}
	return nil
}
