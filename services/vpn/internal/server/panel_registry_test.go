package server

import (
	"bytes"
	"encoding/base64"
	"testing"
)

// TestLoadInlinePanelKeys 验证配置中心的密钥环保留当前版本与历史密钥。
func TestLoadInlinePanelKeys(t *testing.T) {
	historical := bytes.Repeat([]byte{1}, 32)
	active := bytes.Repeat([]byte{2}, 32)
	json := `{"active":2,"keys":{"1":"` + base64.StdEncoding.EncodeToString(historical) + `","2":"` + base64.StdEncoding.EncodeToString(active) + `"}}`
	keys, err := loadPanelKeys("", json)
	if err != nil || keys.active != 2 || !bytes.Equal(keys.keys[1], historical) || !bytes.Equal(keys.keys[2], active) {
		t.Fatal("inline keyring did not preserve the active and historical keys")
	}
	if _, err := loadPanelKeys("another-source", json); err == nil {
		t.Fatal("ambiguous keyring source was accepted")
	}
}

// TestPanelCredentialBinding 验证密文绑定面板、字段和版本，且随机生成 nonce。
func TestPanelCredentialBinding(t *testing.T) {
	keys := panelKeyring{active: 1, keys: map[int][]byte{1: bytes.Repeat([]byte{1}, 32), 2: bytes.Repeat([]byte{2}, 32)}}
	one, err := keys.seal(8, "username", "fixture-user")
	if err != nil {
		t.Fatal(err)
	}
	two, err := keys.seal(8, "username", "fixture-user")
	if err != nil || bytes.Equal(one, two) || bytes.Contains(one, []byte("fixture-user")) {
		t.Fatal("密文未随机化或包含原始账号")
	}
	keys.active = 2
	if got, err := keys.open(8, "username", one); err != nil || got != "fixture-user" {
		t.Fatal("保留历史密钥后旧凭据仍应可读")
	}
	if _, err := keys.open(9, "username", one); err == nil {
		t.Fatal("其他面板可以解密该凭据")
	}
	if _, err := keys.open(8, "password", one); err == nil {
		t.Fatal("账号密文可以作为密码使用")
	}
	one[0] = '2'
	if _, err := keys.open(8, "username", one); err == nil {
		t.Fatal("密钥版本被篡改后认证成功")
	}
}
