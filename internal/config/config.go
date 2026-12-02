package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

// Config holds all runtime settings for gdrive-s3.
type Config struct {
	ConfigFile string
	ListenAddr string

	// S3 authentication and behavior
	S3AccessKey      string
	S3SecretKey      string
	S3Region         string // Optional; if empty, accepts any region in SigV4 scope
	S3Bucket         string // Optional; if set, maps this single bucket directly to GDriveRootFolderID
	AutoCreateBucket bool
	CORSOrigins      []string

	// Google Drive OAuth2 & behavior
	GDriveClientID     string
	GDriveClientSecret string
	GDriveRedirectURI  string
	GDriveRootFolderID string
	GDriveUseTrash     bool
	GDriveAPIBaseURL   string // Overridable for testing
	GDriveUploadBase   string // Overridable for testing

	// Local persistence & temp spool
	DataDir             string
	TempDir             string
	TempSoftLimitBytes  int64
	TempHardLimitBytes  int64
	UploadPartTTL       time.Duration
	PathCacheTTL        time.Duration
	FlushConcurrency    int
	ChunkFlushSizeBytes int64 // Must be a multiple of 256 KiB; defaults to 8 MiB
	LogLevel            string
}

// tomlConfig mirrors the structured config.toml file layout.
type tomlConfig struct {
	Server  tomlServerConfig  `toml:"server"`
	S3      tomlS3Config      `toml:"s3"`
	GDrive  tomlGDriveConfig  `toml:"gdrive"`
	Storage tomlStorageConfig `toml:"storage"`
}

type tomlServerConfig struct {
	Listen   *string `toml:"listen"`
	LogLevel *string `toml:"log_level"`
}

type tomlS3Config struct {
	AccessKey          *string  `toml:"access_key"`
	SecretKey          *string  `toml:"secret_key"`
	Region             *string  `toml:"region"`
	Bucket             *string  `toml:"bucket"`
	AutoCreateBucket   *bool    `toml:"auto_create_bucket"`
	CORSAllowedOrigins []string `toml:"cors_allowed_origins"`
}

type tomlGDriveConfig struct {
	ClientID      *string `toml:"client_id"`
	ClientSecret  *string `toml:"client_secret"`
	RedirectURI   *string `toml:"redirect_uri"`
	RootFolderID  *string `toml:"root_folder_id"`
	UseTrash      *bool   `toml:"use_trash"`
	APIBaseURL    *string `toml:"api_base_url"`
	UploadBaseURL *string `toml:"upload_base_url"`
}

type tomlStorageConfig struct {
	DataDir          *string `toml:"data_dir"`
	TempDir          *string `toml:"temp_dir"`
	TempSoftLimit    *string `toml:"temp_soft_limit"`
	TempHardLimit    *string `toml:"temp_hard_limit"`
	UploadPartTTL    *string `toml:"upload_part_ttl"`
	PathCacheTTL     *string `toml:"path_cache_ttl"`
	FlushConcurrency *int    `toml:"flush_concurrency"`
	FlushChunkSize   *string `toml:"flush_chunk_size"`
}

const (
	KiB = 1024
	MiB = 1024 * KiB
	GiB = 1024 * MiB

	GDriveChunkGranularity = 256 * KiB
)

// Load builds Config using priority: Defaults < config.toml < Environment Variables.
// If configPath is empty, it checks CONFIG_FILE env var, then auto-discovers ./config.toml or /data/config.toml.
func Load(configPath string) (*Config, error) {
	cfg := defaultConfig()

	resolvedPath, explicit := resolveConfigPath(configPath)
	if resolvedPath != "" {
		if err := applyTOMLFile(cfg, resolvedPath); err != nil {
			if explicit || !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("load config file %q: %w", resolvedPath, err)
			}
		} else {
			cfg.ConfigFile = resolvedPath
		}
	}

	if err := applyEnvOverrides(cfg); err != nil {
		return nil, err
	}

	if cfg.TempDir == "" {
		cfg.TempDir = filepath.Join(cfg.DataDir, "tmp")
	}
	if err := cfg.normalizeLimits(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// LoadFromEnv loads configuration with auto-discovered config.toml (if present) and env overrides.
func LoadFromEnv() (*Config, error) {
	return Load("")
}

func defaultConfig() *Config {
	return &Config{
		ListenAddr:          ":9000",
		S3Region:            "us-east-1",
		AutoCreateBucket:    true,
		CORSOrigins:         []string{"*"},
		GDriveRedirectURI:   "http://127.0.0.1:8787/callback",
		GDriveRootFolderID:  "root",
		GDriveUseTrash:      false,
		GDriveAPIBaseURL:    "https://www.googleapis.com/drive/v3",
		GDriveUploadBase:    "https://www.googleapis.com/upload/drive/v3",
		DataDir:             "./data",
		TempDir:             "",
		TempSoftLimitBytes:  16 * GiB,
		TempHardLimitBytes:  18 * GiB,
		UploadPartTTL:       24 * time.Hour,
		PathCacheTTL:        5 * time.Minute,
		FlushConcurrency:    3,
		ChunkFlushSizeBytes: 8 * MiB,
		LogLevel:            "info",
	}
}

func resolveConfigPath(flagPath string) (string, bool) {
	if p := strings.TrimSpace(flagPath); p != "" {
		return p, true
	}
	if p := strings.TrimSpace(os.Getenv("CONFIG_FILE")); p != "" {
		return p, true
	}
	// Auto-discover common locations if present
	candidates := []string{"./config.toml", "/data/config.toml"}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c, false
		}
	}
	return "", false
}

func applyTOMLFile(cfg *Config, path string) error {
	var tc tomlConfig
	meta, err := toml.DecodeFile(path, &tc)
	if err != nil {
		return err
	}
	if undec := meta.Undecoded(); len(undec) > 0 {
		var keys []string
		for _, k := range undec {
			keys = append(keys, k.String())
		}
		return fmt.Errorf("unknown config key(s): %s", strings.Join(keys, ", "))
	}

	if tc.Server.Listen != nil {
		cfg.ListenAddr = strings.TrimSpace(*tc.Server.Listen)
	}
	if tc.Server.LogLevel != nil {
		cfg.LogLevel = strings.ToLower(strings.TrimSpace(*tc.Server.LogLevel))
	}

	if tc.S3.AccessKey != nil {
		cfg.S3AccessKey = strings.TrimSpace(*tc.S3.AccessKey)
	}
	if tc.S3.SecretKey != nil {
		cfg.S3SecretKey = strings.TrimSpace(*tc.S3.SecretKey)
	}
	if tc.S3.Region != nil {
		cfg.S3Region = strings.TrimSpace(*tc.S3.Region)
	}
	if tc.S3.Bucket != nil {
		cfg.S3Bucket = strings.TrimSpace(*tc.S3.Bucket)
	}
	if tc.S3.AutoCreateBucket != nil {
		cfg.AutoCreateBucket = *tc.S3.AutoCreateBucket
	}
	if tc.S3.CORSAllowedOrigins != nil {
		cfg.CORSOrigins = nil
		for _, o := range tc.S3.CORSAllowedOrigins {
			if trimmed := strings.TrimSpace(o); trimmed != "" {
				cfg.CORSOrigins = append(cfg.CORSOrigins, trimmed)
			}
		}
	}

	if tc.GDrive.ClientID != nil {
		cfg.GDriveClientID = strings.TrimSpace(*tc.GDrive.ClientID)
	}
	if tc.GDrive.ClientSecret != nil {
		cfg.GDriveClientSecret = strings.TrimSpace(*tc.GDrive.ClientSecret)
	}
	if tc.GDrive.RedirectURI != nil {
		cfg.GDriveRedirectURI = strings.TrimSpace(*tc.GDrive.RedirectURI)
	}
	if tc.GDrive.RootFolderID != nil {
		cfg.GDriveRootFolderID = strings.TrimSpace(*tc.GDrive.RootFolderID)
	}
	if tc.GDrive.UseTrash != nil {
		cfg.GDriveUseTrash = *tc.GDrive.UseTrash
	}
	if tc.GDrive.APIBaseURL != nil {
		cfg.GDriveAPIBaseURL = strings.TrimRight(strings.TrimSpace(*tc.GDrive.APIBaseURL), "/")
	}
	if tc.GDrive.UploadBaseURL != nil {
		cfg.GDriveUploadBase = strings.TrimRight(strings.TrimSpace(*tc.GDrive.UploadBaseURL), "/")
	}

	if tc.Storage.DataDir != nil {
		cfg.DataDir = strings.TrimSpace(*tc.Storage.DataDir)
	}
	if tc.Storage.TempDir != nil {
		cfg.TempDir = strings.TrimSpace(*tc.Storage.TempDir)
	}
	if tc.Storage.TempSoftLimit != nil {
		n, err := ParseBytes(*tc.Storage.TempSoftLimit)
		if err != nil {
			return fmt.Errorf("invalid storage.temp_soft_limit: %w", err)
		}
		cfg.TempSoftLimitBytes = n
	}
	if tc.Storage.TempHardLimit != nil {
		n, err := ParseBytes(*tc.Storage.TempHardLimit)
		if err != nil {
			return fmt.Errorf("invalid storage.temp_hard_limit: %w", err)
		}
		cfg.TempHardLimitBytes = n
	}
	if tc.Storage.UploadPartTTL != nil {
		d, err := time.ParseDuration(strings.TrimSpace(*tc.Storage.UploadPartTTL))
		if err != nil {
			return fmt.Errorf("invalid storage.upload_part_ttl: %w", err)
		}
		cfg.UploadPartTTL = d
	}
	if tc.Storage.PathCacheTTL != nil {
		d, err := time.ParseDuration(strings.TrimSpace(*tc.Storage.PathCacheTTL))
		if err != nil {
			return fmt.Errorf("invalid storage.path_cache_ttl: %w", err)
		}
		cfg.PathCacheTTL = d
	}
	if tc.Storage.FlushConcurrency != nil && *tc.Storage.FlushConcurrency > 0 {
		cfg.FlushConcurrency = *tc.Storage.FlushConcurrency
	}
	if tc.Storage.FlushChunkSize != nil {
		n, err := ParseBytes(*tc.Storage.FlushChunkSize)
		if err != nil {
			return fmt.Errorf("invalid storage.flush_chunk_size: %w", err)
		}
		cfg.ChunkFlushSizeBytes = n
	}
	return nil
}

func applyEnvOverrides(cfg *Config) error {
	if v := strings.TrimSpace(os.Getenv("LISTEN_ADDR")); v != "" {
		cfg.ListenAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("LOG_LEVEL")); v != "" {
		cfg.LogLevel = strings.ToLower(v)
	}
	if v := strings.TrimSpace(os.Getenv("S3_ACCESS_KEY")); v != "" {
		cfg.S3AccessKey = v
	}
	if v := strings.TrimSpace(os.Getenv("S3_SECRET_KEY")); v != "" {
		cfg.S3SecretKey = v
	}
	if v := strings.TrimSpace(os.Getenv("S3_REGION")); v != "" {
		cfg.S3Region = v
	}
	if v, ok := os.LookupEnv("S3_BUCKET"); ok {
		cfg.S3Bucket = strings.TrimSpace(v)
	}
	if v := strings.TrimSpace(os.Getenv("AUTO_CREATE_BUCKET")); v != "" {
		cfg.AutoCreateBucket = parseBool(v)
	}
	if v := strings.TrimSpace(os.Getenv("CORS_ALLOWED_ORIGINS")); v != "" {
		var origins []string
		for _, o := range strings.Split(v, ",") {
			if trimmed := strings.TrimSpace(o); trimmed != "" {
				origins = append(origins, trimmed)
			}
		}
		cfg.CORSOrigins = origins
	}

	if v := strings.TrimSpace(os.Getenv("GDRIVE_CLIENT_ID")); v != "" {
		cfg.GDriveClientID = v
	}
	if v := strings.TrimSpace(os.Getenv("GDRIVE_CLIENT_SECRET")); v != "" {
		cfg.GDriveClientSecret = v
	}
	if v := strings.TrimSpace(os.Getenv("GDRIVE_REDIRECT_URI")); v != "" {
		cfg.GDriveRedirectURI = v
	}
	if v := strings.TrimSpace(os.Getenv("GDRIVE_ROOT_FOLDER_ID")); v != "" {
		cfg.GDriveRootFolderID = v
	}
	if v := strings.TrimSpace(os.Getenv("GDRIVE_USE_TRASH")); v != "" {
		cfg.GDriveUseTrash = parseBool(v)
	}
	if v := strings.TrimSpace(os.Getenv("GDRIVE_API_BASE_URL")); v != "" {
		cfg.GDriveAPIBaseURL = strings.TrimRight(v, "/")
	}
	if v := strings.TrimSpace(os.Getenv("GDRIVE_UPLOAD_BASE_URL")); v != "" {
		cfg.GDriveUploadBase = strings.TrimRight(v, "/")
	}

	if v := strings.TrimSpace(os.Getenv("DATA_DIR")); v != "" {
		cfg.DataDir = v
	}
	if v := strings.TrimSpace(os.Getenv("TEMP_DIR")); v != "" {
		cfg.TempDir = v
	}
	if v := strings.TrimSpace(os.Getenv("TEMP_SOFT_LIMIT")); v != "" {
		n, err := ParseBytes(v)
		if err != nil {
			return fmt.Errorf("invalid TEMP_SOFT_LIMIT: %w", err)
		}
		cfg.TempSoftLimitBytes = n
	}
	if v := strings.TrimSpace(os.Getenv("TEMP_HARD_LIMIT")); v != "" {
		n, err := ParseBytes(v)
		if err != nil {
			return fmt.Errorf("invalid TEMP_HARD_LIMIT: %w", err)
		}
		cfg.TempHardLimitBytes = n
	}
	if v := strings.TrimSpace(os.Getenv("UPLOAD_PART_TTL")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid UPLOAD_PART_TTL: %w", err)
		}
		cfg.UploadPartTTL = d
	}
	if v := strings.TrimSpace(os.Getenv("PATH_CACHE_TTL")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid PATH_CACHE_TTL: %w", err)
		}
		cfg.PathCacheTTL = d
	}
	if v := strings.TrimSpace(os.Getenv("GDRIVE_FLUSH_CONCURRENCY")); v != "" {
		n, err := strconv.Atoi(v)
		if err == nil && n > 0 {
			cfg.FlushConcurrency = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("GDRIVE_FLUSH_CHUNK_SIZE")); v != "" {
		n, err := ParseBytes(v)
		if err != nil {
			return fmt.Errorf("invalid GDRIVE_FLUSH_CHUNK_SIZE: %w", err)
		}
		cfg.ChunkFlushSizeBytes = n
	}
	return nil
}

func (c *Config) normalizeLimits() error {
	if c.TempHardLimitBytes <= 0 {
		return fmt.Errorf("temp_hard_limit must be positive")
	}
	if c.TempSoftLimitBytes > c.TempHardLimitBytes {
		c.TempSoftLimitBytes = c.TempHardLimitBytes
	}
	if c.ChunkFlushSizeBytes < GDriveChunkGranularity {
		c.ChunkFlushSizeBytes = GDriveChunkGranularity
	}
	// Align down to multiple of 256 KiB required by Google Drive Resumable Upload API.
	c.ChunkFlushSizeBytes = (c.ChunkFlushSizeBytes / GDriveChunkGranularity) * GDriveChunkGranularity
	if c.FlushConcurrency < 1 {
		c.FlushConcurrency = 1
	}
	return nil
}

// ValidateForAuth checks minimal configuration required for the `auth` command.
func (c *Config) ValidateForAuth() error {
	if c.GDriveClientID == "" {
		return fmt.Errorf("gdrive.client_id (GDRIVE_CLIENT_ID) is required")
	}
	if c.GDriveClientSecret == "" {
		return fmt.Errorf("gdrive.client_secret (GDRIVE_CLIENT_SECRET) is required")
	}
	return nil
}

// ValidateForServe checks configuration required to start the S3 gateway.
func (c *Config) ValidateForServe() error {
	if err := c.ValidateForAuth(); err != nil {
		return err
	}
	if c.S3AccessKey == "" {
		return fmt.Errorf("s3.access_key (S3_ACCESS_KEY) is required")
	}
	if c.S3SecretKey == "" {
		return fmt.Errorf("s3.secret_key (S3_SECRET_KEY) is required")
	}
	return nil
}

func (c *Config) TokenPath() string {
	return filepath.Join(c.DataDir, "token.json")
}

func (c *Config) DBPath() string {
	return filepath.Join(c.DataDir, "state.db")
}

func parseBool(v string) bool {
	s := strings.TrimSpace(strings.ToLower(v))
	return s == "1" || s == "true" || s == "yes" || s == "on"
}

func ParseBytes(raw string) (int64, error) {
	s := strings.TrimSpace(strings.ToUpper(raw))
	if s == "" {
		return 0, fmt.Errorf("empty byte size")
	}
	suffixes := []struct {
		suffix string
		mult   int64
	}{
		{"TIB", 1024 * GiB},
		{"TB", 1024 * GiB},
		{"T", 1024 * GiB},
		{"GIB", GiB},
		{"GB", GiB},
		{"G", GiB},
		{"MIB", MiB},
		{"MB", MiB},
		{"M", MiB},
		{"KIB", KiB},
		{"KB", KiB},
		{"K", KiB},
		{"B", 1},
	}
	for _, item := range suffixes {
		if strings.HasSuffix(s, item.suffix) {
			numStr := strings.TrimSpace(strings.TrimSuffix(s, item.suffix))
			n, err := strconv.ParseInt(numStr, 10, 64)
			if err != nil {
				return 0, err
			}
			return n * item.mult, nil
		}
	}
	return strconv.ParseInt(s, 10, 64)
}
