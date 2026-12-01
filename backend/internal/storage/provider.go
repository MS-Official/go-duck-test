package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"time"

	"golang.org/x/crypto/ssh"
	"github.com/pkg/sftp"
	"sync"
	"go-duck-hybrid-test/config"
)

func InitStorage(cfg *config.Config) error {
    // 1. Fetch Remote Credentials if enabled. Deliberately non-fatal: a
    // transient bootstrap failure (network blip, rate limit, expired token)
    // must not disable every configured provider -- only the one that
    // actually depends on the fetched file (e.g. SFTP's key) is at risk, and
    // even that one gets its own retry on next use (see SFTPProvider.connect).
    if err := BootstrapCredentials(cfg); err != nil {
        log.Printf("Warning: storage credential bootstrap failed, continuing with any providers that don't depend on it: %v", err)
    }

	if cfg.GoDuck.Storage.GitHub.Enabled {
		Providers["github"] = NewGitHubProvider(*cfg)
	}
	if cfg.GoDuck.Storage.Azure.Enabled {
		Providers["azure"] = NewAzureProvider(*cfg)
	}
	if cfg.GoDuck.Storage.S3.Enabled {
		Providers["s3"] = NewS3Provider(*cfg)
	}
	if cfg.GoDuck.Storage.GCS.Enabled {
		Providers["gcs"] = NewGCSProvider(*cfg)
	}
	if cfg.GoDuck.Storage.MinIO.Enabled {
		Providers["minio"] = NewS3Provider(*cfg)
	}
	if cfg.GoDuck.Storage.R2.Enabled {
		Providers["r2"] = NewS3Provider(*cfg)
	}
	if cfg.GoDuck.Storage.Generic.Enabled {
		Providers["generic"] = NewS3Provider(*cfg)
	}
	if cfg.GoDuck.Storage.SFTP.Enabled {
		Providers["sftp"] = NewSFTPProvider(*cfg)
	}

    return nil
}

type SFTPProvider struct {
	host       string
	remotePath string
	cfg        config.Config

	mu        sync.Mutex
	client    *sftp.Client
	sshClient *ssh.Client
}

func NewSFTPProvider(cfg config.Config) *SFTPProvider {
	p := &SFTPProvider{
		host:       cfg.GoDuck.Storage.SFTP.Host,
		remotePath: cfg.GoDuck.Storage.SFTP.RemotePath,
		cfg:        cfg,
	}
	p.connect()
	return p
}

// connect dials the SFTP server and swaps in the new client/connection.
// Called both at construction and lazily from ensureConnected, so a boot-time
// dial failure (SFTP host briefly unreachable, key not yet bootstrapped) is
// never permanent -- the very next Upload/Download call retries it.
func (p *SFTPProvider) connect() error {
	sftpCfg := p.cfg.GoDuck.Storage.SFTP

	var authMethod ssh.AuthMethod
	if sftpCfg.Password == "" && sftpCfg.KeyFile != "" {
		keyPath := filepath.Join("config", sftpCfg.KeyFile) // Loaded from remote bootstrap
		if key, err := os.ReadFile(keyPath); err == nil {
			if signer, parseErr := ssh.ParsePrivateKey(key); parseErr == nil {
				authMethod = ssh.PublicKeys(signer)
			} else {
				log.Printf("SFTP: Failed to parse private key %s: %v", keyPath, parseErr)
			}
		} else {
			log.Printf("SFTP: Failed to read key file %s: %v", keyPath, err)
		}
	} else if sftpCfg.Password != "" {
		authMethod = ssh.Password(sftpCfg.Password)
	}

	if authMethod == nil {
		return fmt.Errorf("no usable SFTP auth method (missing key file and password)")
	}

	clientConfig := &ssh.ClientConfig{
		User:            sftpCfg.Username,
		Auth:            []ssh.AuthMethod{authMethod},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         5 * time.Second,
	}

	addr := fmt.Sprintf("%s:%d", sftpCfg.Host, sftpCfg.Port)
	sshConn, err := ssh.Dial("tcp", addr, clientConfig)
	if err != nil {
		log.Printf("SFTP: Failed to dial SSH to %s: %v", addr, err)
		return err
	}

	sftpClient, err := sftp.NewClient(sshConn)
	if err != nil {
		log.Printf("SFTP: Failed to create SFTP client on SSH connection: %v", err)
		sshConn.Close()
		return err
	}

	p.client = sftpClient
	p.sshClient = sshConn
	return nil
}

// ensureConnected verifies the cached connection is actually alive (an idle
// SSH connection can go stale from a network blip without Go noticing until
// the next syscall) and transparently redials if it's missing or dead --
// replacing the old "nil forever after one failed boot-time dial" behavior.
func (p *SFTPProvider) ensureConnected() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.client != nil {
		if _, err := p.client.Getwd(); err == nil {
			return nil
		}
		p.client.Close()
		if p.sshClient != nil {
			p.sshClient.Close()
		}
		p.client = nil
		p.sshClient = nil
	}

	return p.connect()
}

func (p *SFTPProvider) Upload(ctx context.Context, key string, data []byte) (string, error) {
	if err := p.ensureConnected(); err != nil {
		return "", fmt.Errorf("sftp: not connected: %w", err)
	}

	// Calculate absolute remote path
	remotePath := key
	if p.remotePath != "" {
		remotePath = path.Join(p.remotePath, key)
	}

	// Ensure structural integrity
	dir := path.Dir(remotePath)
	p.client.MkdirAll(dir) // Automatically handles parent folders

	f, err := p.client.Create(remotePath)
	if err != nil {
		return "", err
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		return "", err
	}
	return "sftp://" + p.host + "/" + key, nil
}

func (p *SFTPProvider) Download(ctx context.Context, key string) ([]byte, error) {
	if err := p.ensureConnected(); err != nil {
		return nil, fmt.Errorf("sftp: not connected: %w", err)
	}

	remotePath := key
	if p.remotePath != "" {
		remotePath = path.Join(p.remotePath, key)
	}

	f, err := p.client.Open(remotePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	return io.ReadAll(f)
}

func (p *SFTPProvider) Delete(ctx context.Context, key string) error {
	return nil
}

func (p *SFTPProvider) GetSignedURL(ctx context.Context, key string, expires time.Duration) (string, error) {
	return "", nil
}

type GitHubProvider struct {
	owner  string
	repo   string
	branch string
	token  string
}

func NewGitHubProvider(cfg config.Config) *GitHubProvider {
	ghCfg := cfg.GoDuck.Storage.GitHub
	branch := ghCfg.Branch
	if branch == "" {
		branch = "main" // Default safeguard
	}
	return &GitHubProvider{
		owner:  ghCfg.Owner,
		repo:   ghCfg.Repo,
		branch: branch,
		token:  ghCfg.Token,
	}
}

type ghCommitPayload struct {
	Message string `json:"message"`
	Content string `json:"content"`
	Branch  string `json:"branch"`
}

func (p *GitHubProvider) Upload(ctx context.Context, key string, data []byte) (string, error) {
	if p.owner == "" || p.repo == "" {
		return "", fmt.Errorf("GitHub provider missing owner or repo in config")
	}

	url := fmt.Sprintf("https://api.github.com/repos/%s/%s/contents/%s", p.owner, p.repo, key)
	
	payload := ghCommitPayload{
		Message: "Automated upload via GO-DUCK GitHub Provider",
		Content: base64.StdEncoding.EncodeToString(data),
		Branch:  p.branch,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, "PUT", url, bytes.NewBuffer(bodyBytes))
	if err != nil {
		return "", err
	}

	if p.token != "" {
		req.Header.Set("Authorization", "token "+p.token)
	}

	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GitHub failed to upload %s (Status: %d)", url, resp.StatusCode)
	}

	return "gh://" + p.repo + "/" + key, nil
}

func (p *GitHubProvider) Download(ctx context.Context, key string) ([]byte, error) {
	if p.owner == "" || p.repo == "" {
		return nil, fmt.Errorf("GitHub provider missing owner or repo in config")
	}

	url := fmt.Sprintf("https://raw.githubusercontent.com/%s/%s/%s/%s", p.owner, p.repo, p.branch, key)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}

	if p.token != "" {
		req.Header.Set("Authorization", "token "+p.token)
	}

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GitHub failed to fetch %s (Status: %d)", url, resp.StatusCode)
	}

	return io.ReadAll(resp.Body)
}

func (p *GitHubProvider) Delete(ctx context.Context, key string) error {
	return nil
}

func (p *GitHubProvider) GetSignedURL(ctx context.Context, key string, expires time.Duration) (string, error) {
	return "", nil
}

type AzureProvider struct {
	owner   string
	project string
	repo    string
	branch  string
	token   string
}

func NewAzureProvider(cfg config.Config) *AzureProvider {
	azCfg := cfg.GoDuck.Storage.Azure
	branch := azCfg.Branch
	if branch == "" {
		branch = "main" // Default safeguard
	}
	return &AzureProvider{
		owner:   azCfg.Owner,
		project: azCfg.Project,
		repo:    azCfg.Repo,
		branch:  branch,
		token:   azCfg.Token,
	}
}

type azureRefResponse struct {
	Value []struct {
		ObjectId string `json:"objectId"`
	} `json:"value"`
}

type azureRefUpdate struct {
	Name        string `json:"name"`
	OldObjectId string `json:"oldObjectId"`
}

type azureItem struct {
	Path string `json:"path"`
}

type azureNewContent struct {
	Content     string `json:"content"`
	ContentType string `json:"contentType"`
}

type azureChange struct {
	ChangeType string          `json:"changeType"`
	Item       azureItem       `json:"item"`
	NewContent azureNewContent `json:"newContent"`
}

type azureCommit struct {
	Comment string        `json:"comment"`
	Changes []azureChange `json:"changes"`
}

type azurePushPayload struct {
	RefUpdates []azureRefUpdate `json:"refUpdates"`
	Commits    []azureCommit    `json:"commits"`
}

func (p *AzureProvider) Upload(ctx context.Context, key string, data []byte) (string, error) {
	if p.owner == "" || p.project == "" || p.repo == "" {
		return "", fmt.Errorf("Azure provider missing owner, project, or repo in config")
	}

	// 1. Fetch latest commit hash (objectId) for the branch
	refUrl := fmt.Sprintf("https://dev.azure.com/%s/%s/_apis/git/refs?filter=heads/%s&api-version=6.0", p.owner, p.project, p.branch)
	reqRef, err := http.NewRequestWithContext(ctx, "GET", refUrl, nil)
	if err != nil {
		return "", err
	}
	if p.token != "" {
		reqRef.SetBasicAuth("", p.token)
	}

	client := &http.Client{Timeout: 15 * time.Second}
	respRef, err := client.Do(reqRef)
	if err != nil {
		return "", err
	}
	defer respRef.Body.Close()

	if respRef.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Azure failed to fetch branch ref %s (Status: %d)", refUrl, respRef.StatusCode)
	}

	var refRes azureRefResponse
	if err := json.NewDecoder(respRef.Body).Decode(&refRes); err != nil {
		return "", err
	}
	if len(refRes.Value) == 0 {
		return "", fmt.Errorf("Azure branch %s not found", p.branch)
	}
	oldObjectId := refRes.Value[0].ObjectId

	// 2. Push the new commit
	pushUrl := fmt.Sprintf("https://dev.azure.com/%s/%s/_apis/git/repositories/%s/pushes?api-version=6.0", p.owner, p.project, p.repo)
	
	payload := azurePushPayload{
		RefUpdates: []azureRefUpdate{
			{
				Name:        "refs/heads/" + p.branch,
				OldObjectId: oldObjectId,
			},
		},
		Commits: []azureCommit{
			{
				Comment: "Automated upload via GO-DUCK Azure Provider",
				Changes: []azureChange{
					{
						ChangeType: "add",
						Item: azureItem{
							Path: "/" + key,
						},
						NewContent: azureNewContent{
							Content:     base64.StdEncoding.EncodeToString(data),
							ContentType: "base64encoded",
						},
					},
				},
			},
		},
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}

	reqPush, err := http.NewRequestWithContext(ctx, "POST", pushUrl, bytes.NewBuffer(bodyBytes))
	if err != nil {
		return "", err
	}
	reqPush.Header.Set("Content-Type", "application/json")
	if p.token != "" {
		reqPush.SetBasicAuth("", p.token)
	}

	respPush, err := client.Do(reqPush)
	if err != nil {
		return "", err
	}
	defer respPush.Body.Close()

	if respPush.StatusCode != http.StatusCreated && respPush.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Azure failed to upload %s (Status: %d)", pushUrl, respPush.StatusCode)
	}

	return "az://" + p.repo + "/" + key, nil
}

func (p *AzureProvider) Download(ctx context.Context, key string) ([]byte, error) {
	if p.owner == "" || p.project == "" || p.repo == "" {
		return nil, fmt.Errorf("Azure provider missing owner, project, or repo in config")
	}

	url := fmt.Sprintf("https://dev.azure.com/%s/%s/_apis/git/repositories/%s/items?scopePath=/%s&versionDescriptor.version=%s&api-version=6.0", p.owner, p.project, p.repo, key, p.branch)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}

	if p.token != "" {
		req.SetBasicAuth("", p.token)
	}

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Azure failed to fetch %s (Status: %d)", url, resp.StatusCode)
	}

	return io.ReadAll(resp.Body)
}

func (p *AzureProvider) Delete(ctx context.Context, key string) error {
	return nil
}

func (p *AzureProvider) GetSignedURL(ctx context.Context, key string, expires time.Duration) (string, error) {
	return "", nil
}
