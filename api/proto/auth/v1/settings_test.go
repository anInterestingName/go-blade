package authv1_test

import (
	"slices"
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
)

func TestAuthSettingsDefinitions(t *testing.T) {
	defs := authv1.SettingsDefinitions()
	if len(defs) != 3 {
		t.Fatalf("expected 3 auth setting definitions, got %d", len(defs))
	}

	expected := []struct {
		key         string
		defaultBool bool
	}{
		{key: "auth.register.enabled", defaultBool: false},
		{key: "auth.password_reset.enabled", defaultBool: true},
		{key: "auth.login.remember_enabled", defaultBool: true},
	}

	wantModes := []settingsv1.ReadMode{
		settingsv1.ReadMode_READ_MODE_CACHED,
		settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
	}

	if authv1.SettingsNamespace != "auth" {
		t.Fatalf("SettingsNamespace = %q, want auth", authv1.SettingsNamespace)
	}
	for i, tc := range expected {
		def := defs[i]
		if err := def.Validate(); err != nil {
			t.Fatalf("definition %s failed Validate(): %v", tc.key, err)
		}
		if def.Key != tc.key {
			t.Fatalf("defs[%d].Key = %q, want %q", i, def.Key, tc.key)
		}
		if def.Namespace != authv1.SettingsNamespace {
			t.Fatalf("defs[%d].Namespace = %q, want auth", i, def.Namespace)
		}
		if def.Type != settingsv1.ValueType_VALUE_TYPE_BOOL {
			t.Fatalf("defs[%d].Type = %v, want VALUE_TYPE_BOOL", i, def.Type)
		}
		if def.Scope != settingsv1.ScopeTenant {
			t.Fatalf("defs[%d].Scope = %q, want tenant", i, def.Scope)
		}
		if def.DefaultBool != tc.defaultBool {
			t.Fatalf("defs[%d].DefaultBool = %v, want %v", i, def.DefaultBool, tc.defaultBool)
		}
		if !def.AllowServicePrincipal {
			t.Fatalf("defs[%d].AllowServicePrincipal must be true", i)
		}
		if !slices.Equal(def.AllowedReadModes, wantModes) {
			t.Fatalf("defs[%d].AllowedReadModes = %v, want %v", i, def.AllowedReadModes, wantModes)
		}
		if def.DefaultReadMode != settingsv1.ReadMode_READ_MODE_AUTHORITATIVE {
			t.Fatalf("defs[%d].DefaultReadMode = %v, want AUTHORITATIVE", i, def.DefaultReadMode)
		}
		if def.ViewPermission != "auth:settings:view" || def.EditPermission != "auth:settings:edit" {
			t.Fatalf("defs[%d] permissions = (%q, %q), want (auth:settings:view, auth:settings:edit)", i, def.ViewPermission, def.EditPermission)
		}
		if def.StorageKey() != "settings."+tc.key {
			t.Fatalf("defs[%d].StorageKey() = %q, want %q", i, def.StorageKey(), "settings."+tc.key)
		}
	}

	// 验证 SettingsDefinitions 返回独立副本，修改不会污染包级定义
	defs[0].AllowedReadModes[0] = settingsv1.ReadMode_READ_MODE_UNSPECIFIED
	if authv1.RegisterEnabled.AllowedReadModes[0] != settingsv1.ReadMode_READ_MODE_CACHED {
		t.Fatal("mutating returned slice polluted authv1.RegisterEnabled.AllowedReadModes")
	}
}
