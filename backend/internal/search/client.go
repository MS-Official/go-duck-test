package search

import (
	"context"
	"fmt"
	"log"
	"net/url"

	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/elastic/go-elasticsearch/v8/esapi"
    "go-duck-hybrid-test/config"
)

var Client esapi.Transport

func InitElasticsearch(cfg *config.Config) {
	if !cfg.GoDuck.Elasticsearch.Enabled {
		return
	}

	addresses := make([]*url.URL, 0, len(cfg.GoDuck.Elasticsearch.Addresses))
	for _, address := range cfg.GoDuck.Elasticsearch.Addresses {
		parsed, err := url.Parse(address)
		if err != nil {
			log.Fatalf("Invalid Elasticsearch address %q: %s", address, err)
		}
		addresses = append(addresses, parsed)
	}

	client, err := elastictransport.New(elastictransport.Config{
		URLs:     addresses,
		Username: cfg.GoDuck.Elasticsearch.Username,
		Password: cfg.GoDuck.Elasticsearch.Password,
	})
	if err != nil {
		log.Fatalf("Error creating the Elasticsearch client: %s", err)
	}

	res, err := (esapi.InfoRequest{}).Do(context.Background(), client)
	if err != nil {
		log.Fatalf("Error getting response from Elasticsearch: %s", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		log.Fatalf("Error response from Elasticsearch: %s", res.String())
	}

	Client = client
	fmt.Printf("✅ Elasticsearch initialized at %v\n", cfg.GoDuck.Elasticsearch.Addresses)
}
