// Package api embeds the OpenAPI 3.1 contract so cmd/gateway can serve /openapi.yaml
// directly from its binary without parent-directory traversal.
package api

import _ "embed"

// OpenAPISpec holds the embedded bytes of api/openapi.yaml.
//
//go:embed openapi.yaml
var OpenAPISpec []byte
