package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"gdrive-s3/internal/config"
	"gdrive-s3/internal/gdrive"
	"gdrive-s3/internal/s3api"
	"gdrive-s3/internal/store"
	"gdrive-s3/internal/uploader"
)

var Version = "0.2.0"

func main() {
	cmd, configPath, err := parseCLIArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n\n", err)
		printUsage()
		os.Exit(1)
	}

	switch cmd {
	case "version", "-v", "--version":
		fmt.Printf("gdrive-s3 %s\n", Version)
		return
	case "help", "-h", "--help":
		printUsage()
		return
	case "auth":
		if err := runAuth(configPath); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
	case "serve":
		if err := runServe(configPath); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %s\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

// parseCLIArgs accepts `-c / --config <path>` either before or after the subcommand.
func parseCLIArgs(args []string) (cmd, configPath string, err error) {
	cmd = "serve"
	cmdSet := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "-c" || a == "--config":
			if i+1 >= len(args) {
				return "", "", fmt.Errorf("flag %s requires a file path", a)
			}
			configPath = args[i+1]
			i++
		case strings.HasPrefix(a, "-c="):
			configPath = strings.TrimPrefix(a, "-c=")
		case strings.HasPrefix(a, "--config="):
			configPath = strings.TrimPrefix(a, "--config=")
		default:
			if !cmdSet {
				cmd = a
				cmdSet = true
			} else {
				return "", "", fmt.Errorf("unexpected argument: %s", a)
			}
		}
	}
	return cmd, configPath, nil
}

func printUsage() {
	fmt.Println(`gdrive-s3 — Single-binary Google Drive to S3 Gateway (Cloudreve v4 optimized)

Usage:
  gdrive-s3 [-c config.toml] auth      Interactive Google Drive OAuth2 authorization (generates token.json)
  gdrive-s3 [-c config.toml] serve     Start the S3-compatible HTTP gateway (default)
  gdrive-s3 version                    Print version

Flags:
  -c, --config <path>   Path to TOML config file (auto-discovers ./config.toml or /data/config.toml)

Environment variables can optionally override any value in config.toml.`)
}

func runAuth(configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	if err := cfg.ValidateForAuth(); err != nil {
		return err
	}
	if cfg.ConfigFile != "" {
		fmt.Printf("Loaded config: %s\n", cfg.ConfigFile)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return gdrive.RunInteractiveAuth(ctx, cfg)
}

func runServe(configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	if err := cfg.ValidateForServe(); err != nil {
		return err
	}

	logger := newLogger(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tokenSrc, err := gdrive.LoadPersistentTokenSource(ctx, cfg)
	if err != nil {
		return err
	}

	st, err := store.Open(cfg.DBPath())
	if err != nil {
		return err
	}
	defer st.Close()

	quota := store.NewDiskQuota(cfg.TempSoftLimitBytes, cfg.TempHardLimitBytes)
	gdClient := gdrive.NewClient(cfg, tokenSrc, nil)
	resolver := gdrive.NewPathResolver(gdClient, st, cfg)

	upMgr, err := uploader.NewManager(cfg, st, quota, resolver, logger)
	if err != nil {
		return err
	}
	defer upMgr.Close()

	s3Srv := s3api.NewServer(cfg, st, resolver, upMgr, logger)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           s3Srv,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("gdrive-s3 gateway listening",
			"config_file", cfg.ConfigFile,
			"addr", cfg.ListenAddr,
			"region", cfg.S3Region,
			"static_bucket", cfg.S3Bucket,
			"root_folder_id", cfg.GDriveRootFolderID,
			"temp_soft_limit_gib", float64(cfg.TempSoftLimitBytes)/float64(config.GiB),
			"temp_hard_limit_gib", float64(cfg.TempHardLimitBytes)/float64(config.GiB),
		)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down gracefully...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return httpSrv.Shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}

func newLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch levelStr {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}
