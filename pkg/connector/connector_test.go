package connector

import (
	"testing"

	"github.com/conductorone/baton-databricks/pkg/config"
)

// Regression for CXH-2165: with account-hostname unset the Azure/GCP hostname
// calculation must run. A non-empty field default here silently masks it.
func TestResolveHosts(t *testing.T) {
	// The bypass skips the whole hostname calculation, so a dev shell that
	// exports it would make every case below pass without running the code
	// this test is about.
	t.Setenv(envAllowAnyHost, "")

	cases := []struct {
		name            string
		accountHostname string
		hostname        string
		want            string
	}{
		{"explicit override honored", "accounts.custom.databricks.com", "cloud.databricks.com", "accounts.custom.databricks.com"},
		{"unset azure calculates", "", "myorg.azuredatabricks.net", "accounts.azuredatabricks.net"},
		{"unset gcp calculates", "", "myorg.gcp.databricks.com", "accounts.gcp.databricks.com"},
		{"unset aws calculates", "", "cloud.databricks.com", "accounts.cloud.databricks.com"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Databricks{AccountHostname: tc.accountHostname, Hostname: tc.hostname}
			_, got, err := resolveHosts(cfg)
			if err != nil {
				t.Fatalf("resolveHosts() error = %v", err)
			}
			if got != tc.want {
				t.Errorf("resolveHosts() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAccountHostnameFieldHasNoDefault(t *testing.T) {
	if v := config.AccountHostnameField.DefaultValue; v != nil && v != "" {
		t.Errorf("account-hostname field must have no default, got %q", v)
	}
}
