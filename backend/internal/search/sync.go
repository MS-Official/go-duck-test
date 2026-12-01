package search

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/elastic/go-elasticsearch/v8/esapi"
    "go-duck-hybrid-test/config"
)

func SyncToElasticsearch(ctx context.Context, entityName string, id interface{}, data interface{}, cfg *config.Config) error {
	if Client == nil {
		return nil
	}

	indexName := strings.ToLower(fmt.Sprintf("%s%s", cfg.GoDuck.Elasticsearch.IndexPrefix, entityName))
	
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}

	req := esapi.IndexRequest{
		Index:      indexName,
		DocumentID: fmt.Sprintf("%v", id),
		Body:       bytes.NewReader(payload),
		Refresh:    "true",
	}

	res, err := req.Do(ctx, Client)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("error indexing document: %s", res.String())
	}

	return nil
}

func DeleteFromElasticsearch(ctx context.Context, entityName string, id interface{}, cfg *config.Config) error {
	if Client == nil {
		return nil
	}

	indexName := strings.ToLower(fmt.Sprintf("%s%s", cfg.GoDuck.Elasticsearch.IndexPrefix, entityName))

	req := esapi.DeleteRequest{
		Index:      indexName,
		DocumentID: fmt.Sprintf("%v", id),
		Refresh:    "true",
	}

	res, err := req.Do(ctx, Client)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	return nil
}
