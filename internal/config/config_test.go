package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadTOMLAndEnvOverride(t *testing.T) {
	dir := t.TempDir()
	tomlPath := filepath.Join(dir, "config.toml")
	content := `
[server]
listen = ":9099"
log_level = "debug"

[s3]
access_key = "ak-from-toml"
secret_key = "sk-from-toml"
region = "ap-northeast-1"
bucket = "anime"
auto_create_bucket = false
cors_allowed_origins = ["https://pan.example.com"]

[gdrive]
client_id = "cid-toml"
client_secret = "csec-toml"
root_folder_id = "folder-123"
use_trash = true

[storage]
data_dir = "/custom/data"
temp_dir = "/custom/tmp"
temp_soft_limit = "14G"
temp_hard_limit = "18G"
upload_part_ttl = "12h"
path_cache_ttl = "2m"
flush_concurrency = 4
flush_chunk_size = "16M"
`
	if err := os.WriteFile(tomlPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write toml: %v", err)
	}

	// Test env override takes precedence over TOML
	t.Setenv("S3_ACCESS_KEY", "ak-from-env")

	cfg, err := Load(tomlPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.ListenAddr != ":9099" || cfg.LogLevel != "debug" {
		t.Fatalf("unexpected server cfg: %+v", cfg)
	}
	if cfg.S3AccessKey != "ak-from-env" || cfg.S3SecretKey != "sk-from-toml" {
		t.Fatalf("env override failed: ak=%s sk=%s", cfg.S3AccessKey, cfg.S3SecretKey)
	}
	if cfg.S3Bucket != "anime" || cfg.AutoCreateBucket != false {
		t.Fatalf("unexpected s3 cfg: %+v", cfg)
	}
	if cfg.GDriveClientID != "cid-toml" || cfg.GDriveRootFolderID != "folder-123" || !cfg.GDriveUseTrash {
		t.Fatalf("unexpected gdrive cfg: %+v", cfg)
	}
	if cfg.TempSoftLimitBytes != 14*GiB || cfg.TempHardLimitBytes != 18*GiB {
		t.Fatalf("unexpected limits: soft=%d hard=%d", cfg.TempSoftLimitBytes, cfg.TempHardLimitBytes)
	}
	if cfg.UploadPartTTL != 12*time.Hour || cfg.PathCacheTTL != 2*time.Minute || cfg.FlushConcurrency != 4 || cfg.ChunkFlushSizeBytes != 16*MiB {
		t.Fatalf("unexpected storage cfg: %+v", cfg)
	}
}
