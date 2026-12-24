// Package migrations embeds baseline SQL schemas for Blinkut microservices.
package migrations

import "embed"

// FS holds embedded SQL migration files under inventory/, checkout/, and catalog/.
//
//go:embed inventory/*.sql checkout/*.sql catalog/*.sql
var FS embed.FS
