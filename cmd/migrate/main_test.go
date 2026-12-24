package main

import "testing"

func TestBuildAdminDSNs(t *testing.T) {
	dbName, candidates, err := buildAdminDSNs("postgres://avnadmin:pass@pg.aivencloud.com:12345/inventory_db?sslmode=require")
	if err != nil {
		t.Fatalf("buildAdminDSNs: %v", err)
	}
	if dbName != "inventory_db" {
		t.Fatalf("expected dbName=inventory_db, got %q", dbName)
	}
	if len(candidates) != 2 {
		t.Fatalf("expected 2 admin candidates (defaultdb, postgres), got %d", len(candidates))
	}
	want0 := "postgres://avnadmin:pass@pg.aivencloud.com:12345/defaultdb?sslmode=require"
	want1 := "postgres://avnadmin:pass@pg.aivencloud.com:12345/postgres?sslmode=require"
	if candidates[0] != want0 || candidates[1] != want1 {
		t.Fatalf("unexpected candidates: %v", candidates)
	}
}

func TestParseConnConfig_StripsPoolMaxConns(t *testing.T) {
	cfg, err := parseConnConfig("postgres://avnadmin:pass@pg.aivencloud.com:12345/defaultdb?sslmode=require&pool_max_conns=4")
	if err != nil {
		t.Fatalf("parseConnConfig: %v", err)
	}
	if _, exists := cfg.RuntimeParams["pool_max_conns"]; exists {
		t.Fatalf("expected pool_max_conns to be stripped from RuntimeParams, got %v", cfg.RuntimeParams)
	}
}
