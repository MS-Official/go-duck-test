package search

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/elastic/go-elasticsearch/v8/esapi"
    "go-duck-hybrid-test/config"
)

type SearchResult struct {
	Total int64       `json:"total"`
	Hits  []interface{} `json:"hits"`
}

// Spring-style Search Execution with JPA Meta-filters
func ExecuteSearch(ctx context.Context, entityName string, queryParams url.Values, cfg *config.Config) (*SearchResult, error) {
	if Client == nil {
		return nil, fmt.Errorf("elasticsearch client not initialized")
	}

	indexName := strings.ToLower(fmt.Sprintf("%s%s", cfg.GoDuck.Elasticsearch.IndexPrefix, entityName))

	queryStr := queryParams.Get("query")
    
	var must []interface{}
	var mustNot []interface{}
	var filter []interface{}

	if queryStr != "" {
		must = append(must, map[string]interface{}{
			"query_string": map[string]interface{}{
				"query":            queryStr,
				"analyze_wildcard": true,
			},
		})
	}

	// JPA-style Dynamic Filtering for Elasticsearch
	for k, v := range queryParams {
		if k != "query" && k != "page" && k != "size" && k != "federated" && k != "sort" && k != "eager" {
			fieldName := k
			operator := "equals"
			if idx := strings.LastIndex(k, "."); idx != -1 {
				operator = k[idx+1:]
				fieldName = k[:idx]
			}

			val := v[0]

			switch operator {
			case "equals":
				must = append(must, map[string]interface{}{"match": map[string]interface{}{fieldName: val}})
			case "notEquals":
				mustNot = append(mustNot, map[string]interface{}{"match": map[string]interface{}{fieldName: val}})
			case "greaterThan":
				filter = append(filter, map[string]interface{}{"range": map[string]interface{}{fieldName: map[string]interface{}{"gt": val}}})
			case "lessThan":
				filter = append(filter, map[string]interface{}{"range": map[string]interface{}{fieldName: map[string]interface{}{"lt": val}}})
			case "greaterThanOrEqual":
				filter = append(filter, map[string]interface{}{"range": map[string]interface{}{fieldName: map[string]interface{}{"gte": val}}})
			case "lessThanOrEqual":
				filter = append(filter, map[string]interface{}{"range": map[string]interface{}{fieldName: map[string]interface{}{"lte": val}}})
			case "contains":
				must = append(must, map[string]interface{}{"wildcard": map[string]interface{}{fieldName: map[string]interface{}{"value": "*" + strings.ToLower(val) + "*"}}})
			case "doesNotContain":
				mustNot = append(mustNot, map[string]interface{}{"wildcard": map[string]interface{}{fieldName: map[string]interface{}{"value": "*" + strings.ToLower(val) + "*"}}})
			case "in":
				arr := strings.Split(val, ",")
				filter = append(filter, map[string]interface{}{"terms": map[string]interface{}{fieldName: arr}})
			case "notIn":
				arr := strings.Split(val, ",")
				mustNot = append(mustNot, map[string]interface{}{"terms": map[string]interface{}{fieldName: arr}})
			case "specified":
				if val == "true" {
					filter = append(filter, map[string]interface{}{"exists": map[string]interface{}{"field": fieldName}})
				} else {
					mustNot = append(mustNot, map[string]interface{}{"exists": map[string]interface{}{"field": fieldName}})
				}
			default:
				must = append(must, map[string]interface{}{"match": map[string]interface{}{fieldName: val}})
			}
		}
	}

	boolQuery := map[string]interface{}{}
	if len(must) > 0 {
		boolQuery["must"] = must
	}
	if len(mustNot) > 0 {
		boolQuery["must_not"] = mustNot
	}
	if len(filter) > 0 {
		boolQuery["filter"] = filter
	}

	var query map[string]interface{}
	if len(boolQuery) == 0 {
		query = map[string]interface{}{
			"query": map[string]interface{}{
				"match_all": map[string]interface{}{},
			},
		}
	} else {
		query = map[string]interface{}{
			"query": map[string]interface{}{
				"bool": boolQuery,
			},
		}
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(query); err != nil {
		return nil, err
	}

	req := esapi.SearchRequest{
		Index: []string{indexName},
		Body:  &buf,
	}

	res, err := req.Do(ctx, Client)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	if res.IsError() {
		return nil, fmt.Errorf("search error: %s", res.String())
	}

	var r map[string]interface{}
	if err := json.NewDecoder(res.Body).Decode(&r); err != nil {
		return nil, err
	}

	hits := r["hits"].(map[string]interface{})["hits"].([]interface{})
	total := int64(r["hits"].(map[string]interface{})["total"].(map[string]interface{})["value"].(float64))

	results := make([]interface{}, len(hits))
	for i, hit := range hits {
		results[i] = hit.(map[string]interface{})["_source"]
	}

	return &SearchResult{
		Total: total,
		Hits:  results,
	}, nil
}
