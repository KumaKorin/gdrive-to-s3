package gdrive

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"gdrive-s3/internal/config"
)

const DriveScope = "https://www.googleapis.com/auth/drive"

func NewOAuth2Config(cfg *config.Config) *oauth2.Config {
	return &oauth2.Config{
		ClientID:     cfg.GDriveClientID,
		ClientSecret: cfg.GDriveClientSecret,
		RedirectURL:  cfg.GDriveRedirectURI,
		Scopes:       []string{DriveScope},
		Endpoint:     google.Endpoint,
	}
}

// PersistentTokenSource wraps an oauth2.TokenSource and atomically saves refreshed tokens to disk.
type PersistentTokenSource struct {
	mu        sync.Mutex
	tokenPath string
	base      oauth2.TokenSource
	lastToken *oauth2.Token
}

func LoadPersistentTokenSource(ctx context.Context, cfg *config.Config) (*PersistentTokenSource, error) {
	tok, err := LoadTokenFile(cfg.TokenPath())
	if err != nil {
		return nil, fmt.Errorf("load oauth token (%s): %w (run `gdrive-s3 auth` first)", cfg.TokenPath(), err)
	}
	oauthCfg := NewOAuth2Config(cfg)
	base := oauthCfg.TokenSource(ctx, tok)
	return &PersistentTokenSource{
		tokenPath: cfg.TokenPath(),
		base:      base,
		lastToken: tok,
	}, nil
}

func (p *PersistentTokenSource) Token() (*oauth2.Token, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	tok, err := p.base.Token()
	if err != nil {
		return nil, err
	}
	if p.lastToken == nil || tok.AccessToken != p.lastToken.AccessToken || tok.RefreshToken != p.lastToken.RefreshToken {
		// Preserve existing refresh token if Google omits it on refresh.
		if tok.RefreshToken == "" && p.lastToken != nil {
			tok.RefreshToken = p.lastToken.RefreshToken
		}
		if saveErr := SaveTokenFile(p.tokenPath, tok); saveErr == nil {
			p.lastToken = tok
		}
	}
	return tok, nil
}

func LoadTokenFile(path string) (*oauth2.Token, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var tok oauth2.Token
	if err := json.Unmarshal(data, &tok); err != nil {
		return nil, err
	}
	if tok.AccessToken == "" && tok.RefreshToken == "" {
		return nil, errors.New("token file is empty")
	}
	return &tok, nil
}

func SaveTokenFile(path string, tok *oauth2.Token) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(tok, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// RunInteractiveAuth guides the user through Google OAuth2 authorization.
// Works both locally (automatic localhost callback) and in headless Docker/VPS environments (paste redirected URL or code).
func RunInteractiveAuth(ctx context.Context, cfg *config.Config) error {
	oauthCfg := NewOAuth2Config(cfg)
	state := fmt.Sprintf("gdrive-s3-%d", time.Now().UnixNano())
	authURL := oauthCfg.AuthCodeURL(state, oauth2.AccessTypeOffline, oauth2.ApprovalForce)

	codeCh := make(chan string, 2)
	errCh := make(chan error, 2)

	// Try starting a local callback listener if RedirectURL points to a local address.
	var srv *http.Server
	if u, err := url.Parse(cfg.GDriveRedirectURI); err == nil && u.Host != "" {
		if ln, listenErr := net.Listen("tcp", u.Host); listenErr == nil {
			mux := http.NewServeMux()
			cbPath := u.Path
			if cbPath == "" {
				cbPath = "/"
			}
			mux.HandleFunc(cbPath, func(w http.ResponseWriter, r *http.Request) {
				if errParam := r.URL.Query().Get("error"); errParam != "" {
					http.Error(w, "OAuth error: "+errParam, http.StatusBadRequest)
					errCh <- fmt.Errorf("oauth error: %s", errParam)
					return
				}
				code := r.URL.Query().Get("code")
				if code == "" {
					http.Error(w, "Missing code parameter", http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				_, _ = fmt.Fprint(w, "<h2>Authorization successful!</h2><p>You can close this tab and return to the terminal.</p>")
				codeCh <- code
			})
			srv = &http.Server{Handler: mux}
			go func() {
				_ = srv.Serve(ln)
			}()
			defer func() {
				shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_ = srv.Shutdown(shutdownCtx)
			}()
		}
	}

	fmt.Println("============================================================")
	fmt.Println("Google Drive OAuth2 Authorization")
	fmt.Println("============================================================")
	fmt.Println("1. Open the following URL in your browser and sign in:")
	fmt.Println()
	fmt.Println(authURL)
	fmt.Println()
	if srv != nil {
		fmt.Printf("2. Waiting for callback on %s ...\n", cfg.GDriveRedirectURI)
		fmt.Println("   (If running in Docker / remote VPS, after authorizing your browser will redirect to a localhost URL that fails to load — simply copy that FULL URL or the `code=...` value and paste it below.)")
	} else {
		fmt.Println("2. After authorizing, copy the FULL redirected URL (or the `code` query value) and paste it below:")
	}
	fmt.Print("\nPaste callback URL or code (or wait for local callback): ")

	// Read from stdin in background so either local callback or manual paste succeeds.
	go func() {
		reader := bufio.NewReader(os.Stdin)
		line, err := reader.ReadString('\n')
		if err != nil && strings.TrimSpace(line) == "" {
			return
		}
		code := extractCode(strings.TrimSpace(line))
		if code != "" {
			codeCh <- code
		}
	}()

	var code string
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		return err
	case code = <-codeCh:
	}

	tok, err := oauthCfg.Exchange(ctx, code)
	if err != nil {
		return fmt.Errorf("exchange authorization code: %w", err)
	}
	if tok.RefreshToken == "" {
		fmt.Println("\n[WARN] Google did not return a refresh_token. If you previously authorized this app, revoke it at https://myaccount.google.com/permissions and run `gdrive-s3 auth` again.")
	}
	if err := SaveTokenFile(cfg.TokenPath(), tok); err != nil {
		return fmt.Errorf("save token file: %w", err)
	}
	fmt.Printf("\nSuccess! Token saved to %s\n", cfg.TokenPath())
	return nil
}

func extractCode(input string) string {
	if input == "" {
		return ""
	}
	if strings.Contains(input, "://") || strings.Contains(input, "code=") {
		if u, err := url.Parse(input); err == nil {
			if c := u.Query().Get("code"); c != "" {
				return c
			}
		}
		if q, err := url.ParseQuery(strings.TrimPrefix(input, "?")); err == nil {
			if c := q.Get("code"); c != "" {
				return c
			}
		}
	}
	return input
}
