package config

import (
	"strings"
	"testing"
)

func TestValidateBrowserSession_ProdRequires32ByteCSRFSecret(t *testing.T) {
	cases := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name:    "disabled_allows_empty_secret",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: false, Development: false, CSRFSecret: ""}},
			wantErr: false,
		},
		{
			name:    "dev_allows_empty_secret_at_config_layer",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: true, Development: true, CSRFSecret: ""}},
			wantErr: false,
		},
		{
			name:    "prod_missing_csrf_secret_fails_fast",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: true, Development: false, CSRFSecret: ""}},
			wantErr: true,
		},
		{
			name:    "prod_short_csrf_secret_fails_fast",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: true, Development: false, CSRFSecret: strings.Repeat("k", 31)}},
			wantErr: true,
		},
		{
			name:    "prod_32_byte_csrf_secret_succeeds",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: true, Development: false, CSRFSecret: strings.Repeat("k", 32)}},
			wantErr: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.ValidateBrowserSession()
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
