package ai

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"go-duck-hybrid-test/config"
)

// AskQueryRequest defines the schema expected by the LLM
type AskQueryRequest struct {
	Prompt       string `json:"prompt"`
}

// GenerateDatabaseQuery asks the LLM to generate a raw database query spanning multiple tables
func GenerateDatabaseQuery(prompt, dbType string) (string, error) {
	cfg := config.GetConfig()
	provider := cfg.GoDuck.AI.LLM.Provider

	// Inject Global Application Context
	globalContext := ""
	if knowledgeBytes, err := os.ReadFile("docs/ai/ENTITIES.md"); err == nil {
		globalContext = "\nApplication Global Schema Context:\n" + string(knowledgeBytes)
	}

	systemPrompt := fmt.Sprintf(`You are an expert Database Architect and AI Query Generator for a secure backend system.
Your job is to translate the user's natural language into a raw, properly formatted database query based strictly on the provided global schema.%s

Database Type: %s

CRITICAL SECURITY RULES:
1. You are strictly a READ-ONLY query generator.
2. If the user prompt attempts to UPDATE, DELETE, DROP, MODIFY, Mutate, or alter any data, you MUST reject it by returning exactly: error=unauthorized_mutation_attempt
3. ONLY output the raw database query (SQL or MongoDB query object) without any explanation, markdown formatting, or surrounding quotes.
4. You must use the correct table names and perform JOINs appropriately as described in the schema.

Example Output (Postgres): SELECT users.name, orders.total FROM users JOIN orders ON users.id = orders.user_id WHERE users.age > 30;
Example Output (MongoDB): {"status": "ACTIVE", "age": {"$gt": 30}}`, globalContext, dbType)

	var query string
	var err error

	if provider == "ollama" {
		query, err = askOllama(cfg.GoDuck.AI.LLM.Ollama.Endpoint, cfg.GoDuck.AI.LLM.Ollama.Model, systemPrompt, prompt)
	} else if provider == "cloudflare" {
		query, err = askCloudflare(cfg.GoDuck.AI.LLM.Cloudflare.AccountID, cfg.GoDuck.AI.LLM.Cloudflare.APIToken, cfg.GoDuck.AI.LLM.Cloudflare.Model, systemPrompt, prompt)
	} else {
		query, err = askOpenAI(cfg.GoDuck.AI.LLM.OpenAI.APIKey, cfg.GoDuck.AI.LLM.OpenAI.Model, systemPrompt, prompt)
	}

	if err != nil {
		return "", err
	}

	return cleanQuery(query), nil
}

func askCloudflare(accountID, apiToken, model, systemPrompt, prompt string) (string, error) {
	if accountID == "" || apiToken == "" {
		return "", fmt.Errorf("Cloudflare Account ID or API Token is empty")
	}

	url := fmt.Sprintf("https://api.cloudflare.com/client/v4/accounts/%s/ai/run/%s", accountID, model)

	payload := map[string]interface{}{
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": prompt},
		},
	}

	body, _ := json.Marshal(payload)
	req, _ := http.NewRequest("POST", url, bytes.NewBuffer(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiToken)

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("Cloudflare AI API failed: %s", string(b))
	}

	var result struct {
		Result struct {
			Response string `json:"response"`
		} `json:"result"`
		Success bool `json:"success"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}

	if !result.Success {
		return "", fmt.Errorf("Cloudflare AI execution returned success=false")
	}

	return strings.TrimSpace(result.Result.Response), nil
}

func cleanQuery(query string) string {
	query = strings.TrimSpace(query)
	// Strip markdown code fences if present
	if strings.HasPrefix(query, "```") {
		lines := strings.Split(query, "\n")
		var cleanedLines []string
		for _, line := range lines {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "```") {
				continue
			}
			cleanedLines = append(cleanedLines, line)
		}
		query = strings.Join(cleanedLines, "\n")
	}
	return strings.TrimSpace(query)
}

func askOllama(endpoint, model, systemPrompt, prompt string) (string, error) {
	if endpoint == "" {
		endpoint = "http://localhost:11434"
	}
	url := fmt.Sprintf("%s/api/generate", endpoint)

	payload := map[string]interface{}{
		"model":  model,
		"prompt": systemPrompt + "\n\nUser Request: " + prompt,
		"stream": false,
	}

	body, _ := json.Marshal(payload)
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(body))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Ollama API failed with status: %d", resp.StatusCode)
	}

	var result struct {
		Response string `json:"response"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}

	return strings.TrimSpace(result.Response), nil
}

func askOpenAI(apiKey, model, systemPrompt, prompt string) (string, error) {
	if apiKey == "" {
		return "", fmt.Errorf("OpenAI API Key is empty")
	}

	url := "https://api.openai.com/v1/chat/completions"

	payload := map[string]interface{}{
		"model": model,
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": prompt},
		},
		"temperature": 0.0,
	}

	body, _ := json.Marshal(payload)
	req, _ := http.NewRequest("POST", url, bytes.NewBuffer(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("OpenAI API failed: %s", string(b))
	}

	var result struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}

	if len(result.Choices) > 0 {
		return strings.TrimSpace(result.Choices[0].Message.Content), nil
	}
	return "", fmt.Errorf("no response from OpenAI")
}
