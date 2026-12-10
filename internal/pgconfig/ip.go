package pgconfig

import (
	"context"
	"fmt"
	"net"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ForceIPVersion applies the native DB_IP_VERSION choice to pgx TCP dials.
// An empty version keeps pgx and the host resolver's normal behavior.
func ForceIPVersion(config *pgxpool.Config, version string) error {
	if version == "" {
		return nil
	}
	network := ""
	switch version {
	case "ipv4":
		network = "tcp4"
	case "ipv6":
		network = "tcp6"
	default:
		return fmt.Errorf("invalid database IP version %q", version)
	}
	original := config.ConnConfig.DialFunc
	if original == nil {
		dialer := &net.Dialer{Timeout: config.ConnConfig.ConnectTimeout}
		original = dialer.DialContext
	}
	config.ConnConfig.DialFunc = func(ctx context.Context, _ string, address string) (net.Conn, error) {
		return original(ctx, network, address)
	}
	return nil
}
