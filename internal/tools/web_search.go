//go:build linux

package tools

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/llm"
)

const webSearch = "web_search"

func searchDefinition() llm.Tool {
	return llm.Tool{
		Name:        webSearch,
		Description: "Search the web with Tavily for current information and source-linked excerpts. Use shell in the sandbox to fetch or browse source pages.",
		Parameters: []byte(`{
		"type":"object","additionalProperties":false,"required":["query"],
		"properties":{
			"query":{"type":"string","description":"Search query."},
			"search_depth":{"type":"string","enum":["basic","advanced","fast","ultra-fast"],"description":"Defaults to Tavily's basic search. Advanced uses two credits instead of one."},
			"topic":{"type":"string","enum":["general","news","finance"]},
			"time_range":{"type":"string","enum":["day","week","month","year"]},
			"include_domains":{"type":"array","items":{"type":"string"}},
			"exclude_domains":{"type":"array","items":{"type":"string"}}
		}
	}`),
	}
}

type searchArguments struct {
	Query          string   `json:"query"`
	SearchDepth    string   `json:"search_depth,omitempty"`
	Topic          string   `json:"topic,omitempty"`
	TimeRange      string   `json:"time_range,omitempty"`
	IncludeDomains []string `json:"include_domains,omitempty"`
	ExcludeDomains []string `json:"exclude_domains,omitempty"`
}

type searchResponse struct {
	Query   *string        `json:"query"`
	Results []searchResult `json:"results"`
}

type searchResult struct {
	Title         string  `json:"title"`
	URL           string  `json:"url"`
	Content       string  `json:"content"`
	Score         float64 `json:"score"`
	PublishedDate string  `json:"published_date,omitempty"`
}

func (r *Registry) webSearch(ctx context.Context, args searchArguments) result {
	body, err := json.Marshal(args)
	if err != nil {
		return failure("web search: cannot encode request")
	}
	// RoundTrip has no response deadline. Match Tavily Search's SDK default:
	// https://docs.tavily.com/sdk/python/reference#tavily-search
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.tavily.com/search", bytes.NewReader(body))
	if err != nil {
		return failure("web search: cannot create request")
	}
	req.Header.Set("Authorization", "Bearer "+string(r.search.TavilyAPIKey))
	req.Header.Set("Content-Type", "application/json")
	// RoundTrip never follows redirects or retries a rejected search.
	resp, err := r.transport.RoundTrip(req)
	if err != nil {
		if ctx.Err() != nil {
			return failure(ctx.Err().Error())
		}
		return failure("web search: transport failure")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return failure(fmt.Sprintf("web search: HTTP %d", resp.StatusCode))
	}
	var response searchResponse
	if err := json.UnmarshalRead(resp.Body, &response); err != nil || response.Query == nil || response.Results == nil {
		if ctx.Err() != nil {
			return failure(ctx.Err().Error())
		}
		return failure("web search: invalid response")
	}
	for _, source := range response.Results {
		if source.URL == "" {
			return failure("web search: invalid response")
		}
	}
	return encode(response, "")
}
