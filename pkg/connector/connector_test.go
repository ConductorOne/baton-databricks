package connector

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/conductorone/baton-databricks/pkg/config"
	"github.com/conductorone/baton-databricks/pkg/databricks"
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

func TestHostRejections(t *testing.T) {
	t.Setenv(envAllowAnyHost, "")

	check := func(cfg *config.Databricks, baseURL string) error {
		if baseURL != "" {
			return validateBaseURL(baseURL)
		}
		_, _, err := resolveHosts(cfg)
		return err
	}

	cases := []struct {
		name     string
		field    string
		value    string
		sentinel error
	}{
		{"hostname other domain", "hostname", "evil.com", databricks.ErrHostNotDatabricks},
		{"hostname suffix lookalike", "hostname", "evildatabricks.com", databricks.ErrHostNotDatabricks},
		{"hostname as subdomain of attacker", "hostname", "databricks.com.evil.com", databricks.ErrHostNotDatabricks},
		{"hostname ip", "hostname", "1.2.3.4", databricks.ErrHostNotDatabricks},
		{"hostname other port", "hostname", "cloud.databricks.com:8443", nil},
		{"hostname with scheme", "hostname", "https://cloud.databricks.com", nil},
		{"hostname non-ascii", "hostname", "\u0130.cloud.databricks.com", nil},
		{"hostname empty", "hostname", "", nil},
		{"hostname under no cloud zone", "hostname", "foo.databricks.us", databricks.ErrNoAccountZone},
		{"hostname bare domain", "hostname", "databricks.com", databricks.ErrNoAccountZone},
		{"account-hostname not an account host", "account-hostname", "mycompany.cloud.databricks.com", databricks.ErrNotAccountHost},
		{"account-hostname other domain", "account-hostname", "accounts.evil.com", databricks.ErrHostNotDatabricks},
		{"account-hostname bare prefix", "account-hostname", "accounts.", databricks.ErrHostNotDatabricks},
		{"base-url other domain", "base-url", "https://evil.com", databricks.ErrHostNotDatabricks},
		{"base-url userinfo trick", "base-url", "https://x.cloud.databricks.com@evil.com", databricks.ErrHostNotDatabricks},
		{"base-url scheme-relative", "base-url", "//evil.com", databricks.ErrHostNotDatabricks},
		{"base-url other port", "base-url", "https://cloud.databricks.com:8443", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Databricks{Hostname: "cloud.databricks.com"}
			baseURL := ""
			switch tc.field {
			case "hostname":
				cfg.Hostname = tc.value
			case "account-hostname":
				cfg.AccountHostname = tc.value
			case "base-url":
				baseURL = tc.value
			}

			err := check(cfg, baseURL)
			require.Error(t, err)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			if tc.sentinel != nil {
				require.True(t, errors.Is(err, tc.sentinel), "want %v, got %v", tc.sentinel, err)
			}
		})
	}
}

func TestHostAccepted(t *testing.T) {
	t.Setenv(envAllowAnyHost, "")

	cases := []struct {
		name        string
		hostname    string
		account     string
		wantHost    string
		wantAccount string
	}{
		{"default https port is dropped", "cloud.databricks.com:443", "", "cloud.databricks.com", "accounts.cloud.databricks.com"},
		{"account default https port is dropped", "cloud.databricks.com", "accounts.cloud.databricks.com:443", "cloud.databricks.com", "accounts.cloud.databricks.com"},
		{"unmapped suffix with explicit account host", "foo.databricks.us", "accounts.cloud.databricks.us", "foo.databricks.us", "accounts.cloud.databricks.us"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			host, account, err := resolveHosts(&config.Databricks{Hostname: tc.hostname, AccountHostname: tc.account})
			require.NoError(t, err)
			require.Equal(t, tc.wantHost, host)
			require.Equal(t, tc.wantAccount, account)
		})
	}
}

func TestAllowAnyHostEnv(t *testing.T) {
	cases := []struct {
		value  string
		bypass bool
	}{
		{"0", false},
		{"false", false},
		{"yes", false},
		{"1", true},
		{"true", true},
	}
	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv(envAllowAnyHost, tc.value)

			_, _, hostErr := resolveHosts(&config.Databricks{Hostname: "evil.com"})
			baseErr := validateBaseURL("https://evil.com")
			if tc.bypass {
				require.NoError(t, hostErr)
				require.NoError(t, baseErr)
				return
			}
			require.ErrorIs(t, hostErr, databricks.ErrHostNotDatabricks)
			require.ErrorIs(t, baseErr, databricks.ErrHostNotDatabricks)
		})
	}
}

func TestResolveHostsBypassNormalises(t *testing.T) {
	t.Setenv(envAllowAnyHost, "1")

	host, account, err := resolveHosts(&config.Databricks{Hostname: " LocalHost:8765. "})
	require.NoError(t, err)
	require.Equal(t, "localhost:8765", host)
	require.Equal(t, "accounts.localhost:8765", account)

	host, account, err = resolveHosts(&config.Databricks{Hostname: "localhost:8765", AccountHostname: "localhost:8765"})
	require.NoError(t, err)
	require.Equal(t, "localhost:8765", host)
	require.Equal(t, "localhost:8765", account)
}
