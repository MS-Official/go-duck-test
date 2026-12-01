package storage

import (
	"fmt"
	"io/ioutil"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"go-duck-hybrid-test/config"
)

// BootstrapCredentials pulls secret files (id_rsa, service.json) from a remote provider before app start
func BootstrapCredentials(cfg *config.Config) error {
	if !cfg.GoDuck.Storage.Bootstrap.Enabled {
		return nil
	}

	log.Printf("🚀 Starting Remote Credential Bootstrapping from %s...", cfg.GoDuck.Storage.Bootstrap.Provider)
	
	client := &http.Client{}
	b := cfg.GoDuck.Storage.Bootstrap

	for _, filename := range b.Files {
		var url string
		var req *http.Request

		if b.Provider == "azure" {
			url = fmt.Sprintf("https://dev.azure.com/%s/%s/_apis/git/repositories/%s/items?scopePath=/%s&api-version=6.0", b.Owner, b.Project, b.Repo, filename)
			req, _ = http.NewRequest("GET", url, nil)
			if b.Token != "" {
				req.SetBasicAuth("", b.Token)
			}
		} else if b.Provider == "bitbucket" {
			url = fmt.Sprintf("https://api.bitbucket.org/2.0/repositories/%s/%s/src/%s/%s", b.Owner, b.Repo, b.Branch, filename)
			req, _ = http.NewRequest("GET", url, nil)
			if b.Token != "" {
				if b.Username != "" {
					req.SetBasicAuth(b.Username, b.Token)
				} else {
					req.Header.Set("Authorization", "Bearer "+b.Token)
				}
			}
		} else {
			url = fmt.Sprintf("https://raw.githubusercontent.com/%s/%s/%s/%s", b.Owner, b.Repo, b.Branch, filename)
			req, _ = http.NewRequest("GET", url, nil)
			if b.Token != "" {
				req.Header.Set("Authorization", "token "+b.Token)
			}
		}

		resp, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("failed to fetch %s: %v", filename, err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != 200 {
			return fmt.Errorf("GitHub returned %d for %s", resp.StatusCode, filename)
		}

		body, _ := ioutil.ReadAll(resp.Body)
		
		// Save to local config folder (K8s ephemeral storage)
		dest := filepath.Join("config", filename)
		os.MkdirAll("config", 0755)
		
		if err := ioutil.WriteFile(dest, body, 0600); err != nil {
			return fmt.Errorf("failed to write bootstrap file %s: %v", filename, err)
		}
		
		log.Printf("✅ Successfully bootstrapped: %s", filename)
	}
	
	return nil
}
