
package wso2

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/logger"
)

type TokenResponse struct {
	AccessToken string `json:"access_token"`
	Scope       string `json:"scope"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
}

func RegisterAPI(appConfig *config.Config) error {
	wso2Config := appConfig.GoDuck.Integrations.WSO2
	if !wso2Config.Enabled {
		return nil
	}

	logger.Info("Starting WSO2 APIM Publisher Registration...")

	// 1. Authenticate to get OAuth2 Access Token
	token, err := getAccessToken(wso2Config.PublisherURL, wso2Config.ClientID, wso2Config.ClientSecret)
	if err != nil {
		return fmt.Errorf("failed to authenticate with WSO2: %v", err)
	}

	// 2. Locate swagger.json
	swaggerPath := filepath.Join("docs", "swagger.json")
	if _, err := os.Stat(swaggerPath); os.IsNotExist(err) {
		return fmt.Errorf("swagger.json not found at %s. Cannot register with WSO2", swaggerPath)
	}

	// 3. Register via /apis/import-openapi
	err = importOpenAPI(wso2Config.PublisherURL, token, swaggerPath)
	if err != nil {
		return fmt.Errorf("failed to import OpenAPI to WSO2: %v", err)
	}

	logger.Info("Successfully registered API with WSO2 Publisher!")
	return nil
}

func getAccessToken(publisherURL, clientID, clientSecret string) (string, error) {
	// WSO2 DCR/Token endpoint is typically exposed at /oauth2/token on the Gateway or KM
	// If the PublisherURL is https://localhost:9443/api/am/publisher/v3, 
	// Token URL is typically https://localhost:9443/oauth2/token
	baseURL := publisherURL[:len(publisherURL)-len("/api/am/publisher/v3")]
	tokenURL := baseURL + "/oauth2/token"

	data := "grant_type=client_credentials&scope=apim:api_create apim:api_publish"
	req, err := http.NewRequest("POST", tokenURL, bytes.NewBufferString(data))
	if err != nil {
		return "", err
	}

	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(clientID, clientSecret)

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("token request failed with status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var tokenRes TokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&tokenRes); err != nil {
		return "", err
	}

	return tokenRes.AccessToken, nil
}

func importOpenAPI(publisherURL, token, swaggerPath string) error {
	importURL := publisherURL + "/apis/import-openapi"

	file, err := os.Open(swaggerPath)
	if err != nil {
		return err
	}
	defer file.Close()

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	// Additional data fields
	_ = writer.WriteField("additionalProperties", `{"visibility":"PUBLIC"}`)

	// File field
	part, err := writer.CreateFormFile("file", filepath.Base(swaggerPath))
	if err != nil {
		return err
	}
	_, err = io.Copy(part, file)
	if err != nil {
		return err
	}

	err = writer.Close()
	if err != nil {
		return err
	}

	req, err := http.NewRequest("POST", importURL, body)
	if err != nil {
		return err
	}

	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", writer.FormDataContentType())

	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("import failed with status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	return nil
}
