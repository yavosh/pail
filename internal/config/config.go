// Package config parses pail's flags and PAIL_* environment variables.
package config

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"strconv"
)

// Config holds the settings for one pail process.
type Config struct {
	Addr             string
	ConsoleAddr      string
	TLSAddr          string
	TLSCert          string
	TLSKey           string
	DataDir          string
	AccessKeyID      string
	SecretAccessKey  string
	Region           string
	Domain           string
	LogLevel         slog.Level
	SNSTLSSkipVerify bool
	CognitoConfig    string
	Version          bool
	Healthcheck      bool
}

// Parse reads args, then fills every setting a flag did not set from getenv.
// Flag defaults are static, so --help never prints an environment value.
func Parse(args []string, getenv func(string) string) (Config, error) {
	var c Config
	var level string

	fs := flag.NewFlagSet("pail", flag.ContinueOnError)
	fs.StringVar(&c.Addr, "addr", "127.0.0.1:9000", "HTTP listen address (env PAIL_ADDR)")
	fs.StringVar(&c.ConsoleAddr, "console-addr", "", "separate HTTP listen address for the browser console (env PAIL_CONSOLE_ADDR)")
	fs.StringVar(&c.TLSAddr, "add-tls-addr", "", "additional HTTPS listen address (env PAIL_ADD_TLS_ADDR)")
	fs.StringVar(&c.TLSAddr, "add-tls-add", "", "alias for --add-tls-addr")
	fs.StringVar(&c.TLSCert, "tls-cert", "", "PEM certificate file for HTTPS (env PAIL_TLS_CERT)")
	fs.StringVar(&c.TLSKey, "tls-key", "", "PEM private key file for HTTPS (env PAIL_TLS_KEY)")
	fs.StringVar(&c.DataDir, "data", "./data", "data directory (env PAIL_DATA)")
	fs.StringVar(&c.AccessKeyID, "access-key", "", "access key ID, required (env PAIL_ACCESS_KEY_ID)")
	fs.StringVar(&c.SecretAccessKey, "secret-key", "", "secret access key, required; prefer env PAIL_SECRET_ACCESS_KEY")
	fs.StringVar(&c.Region, "region", "us-east-1", "region (env PAIL_REGION)")
	fs.StringVar(&c.Domain, "domain", "", "base domain for virtual-hosted-style requests; empty turns it off (env PAIL_DOMAIN)")
	fs.StringVar(&level, "log-level", "info", "log level: debug, info, warn, or error (env PAIL_LOG_LEVEL)")
	fs.BoolVar(&c.SNSTLSSkipVerify, "sns-tls-skip-verify", false, "do not verify the certificates of HTTPS subscription endpoints; for local testing only (env PAIL_SNS_TLS_SKIP_VERIFY)")
	fs.StringVar(&c.CognitoConfig, "cognito-config", "", "Cognito user pool config file; empty turns Cognito off (env PAIL_COGNITO_CONFIG)")
	fs.BoolVar(&c.Version, "version", false, "print the version and exit")
	fs.BoolVar(&c.Healthcheck, "healthcheck", false, "check that a pail at --addr answers /_pail/health, then exit; needs no keys")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	set["add-tls-addr"] = set["add-tls-addr"] || set["add-tls-add"]
	envs := []struct {
		flag, env string
		dst       *string
	}{
		{"addr", "PAIL_ADDR", &c.Addr},
		{"console-addr", "PAIL_CONSOLE_ADDR", &c.ConsoleAddr},
		{"add-tls-addr", "PAIL_ADD_TLS_ADDR", &c.TLSAddr},
		{"tls-cert", "PAIL_TLS_CERT", &c.TLSCert},
		{"tls-key", "PAIL_TLS_KEY", &c.TLSKey},
		{"data", "PAIL_DATA", &c.DataDir},
		{"access-key", "PAIL_ACCESS_KEY_ID", &c.AccessKeyID},
		{"secret-key", "PAIL_SECRET_ACCESS_KEY", &c.SecretAccessKey},
		{"region", "PAIL_REGION", &c.Region},
		{"domain", "PAIL_DOMAIN", &c.Domain},
		{"log-level", "PAIL_LOG_LEVEL", &level},
		{"cognito-config", "PAIL_COGNITO_CONFIG", &c.CognitoConfig},
	}
	for _, e := range envs {
		if set[e.flag] {
			continue
		}
		if v := getenv(e.env); v != "" {
			*e.dst = v
		}
	}

	if v := getenv("PAIL_SNS_TLS_SKIP_VERIFY"); v != "" && !set["sns-tls-skip-verify"] {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return Config{}, fmt.Errorf("invalid PAIL_SNS_TLS_SKIP_VERIFY %q: set it to true or false: %w", v, err)
		}
		c.SNSTLSSkipVerify = b
	}

	if err := c.LogLevel.UnmarshalText([]byte(level)); err != nil {
		return Config{}, fmt.Errorf("invalid log level %q: set --log-level or PAIL_LOG_LEVEL to debug, info, warn, or error: %w", level, err)
	}
	return c, nil
}

// Validate reports missing required settings and incomplete TLS settings.
func (c Config) Validate() error {
	var errs []error
	if c.Addr == "" {
		errs = append(errs, errors.New("missing listen address: set --addr or PAIL_ADDR"))
	}
	if c.AccessKeyID == "" {
		errs = append(errs, errors.New("missing access key: set --access-key or PAIL_ACCESS_KEY_ID"))
	}
	if c.SecretAccessKey == "" {
		errs = append(errs, errors.New("missing secret key: set --secret-key or PAIL_SECRET_ACCESS_KEY"))
	}
	tlsConfigured := c.TLSAddr != "" || c.TLSCert != "" || c.TLSKey != ""
	if tlsConfigured && (c.TLSAddr == "" || c.TLSCert == "" || c.TLSKey == "") {
		errs = append(errs, errors.New("--add-tls-addr, --tls-cert, and --tls-key are required together"))
	}
	return errors.Join(errs...)
}
