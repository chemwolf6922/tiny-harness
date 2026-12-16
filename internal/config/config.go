package config

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/url"
	"regexp"
	"strings"
	"unicode"
)

type Config struct {
	Feishu   Feishu    `json:"feishu"`
	LLM      LLM       `json:"llm"`
	Search   Search    `json:"search"`
	ImageGen *ImageGen `json:"image_gen"`
}

type Feishu struct {
	Domain    string `json:"domain"`
	AppID     string `json:"app_id"`
	AppSecret Secret `json:"app_secret"`
}

type LLM struct {
	Endpoint        string `json:"endpoint"`
	APIKey          Secret `json:"api_key"`
	Model           string `json:"model"`
	ReasoningEffort string `json:"reasoning_effort"`
	ContextWindow   int    `json:"context_window"`
	MaxOutputTokens int    `json:"max_output_tokens"`
}

type Search struct {
	TavilyAPIKey Secret `json:"tavily_api_key"`
}

type ImageGen struct {
	Endpoint   string `json:"endpoint"`
	APIKey     Secret `json:"api_key"`
	Deployment string `json:"deployment"`
}

type Secret string

func (Secret) Format(state fmt.State, _ rune) {
	_, _ = io.WriteString(state, "[redacted]")
}

func (Secret) MarshalText() ([]byte, error) {
	return []byte("[redacted]"), nil
}

func (secret Secret) valid() bool {
	return strings.TrimSpace(string(secret)) != "" && !strings.ContainsAny(string(secret), "\r\n")
}

var rejectNull = json.UnmarshalFromFunc(func(decoder *jsontext.Decoder, _ any) error {
	if decoder.PeekKind() == 'n' {
		return errors.New("null config value")
	}
	return errors.ErrUnsupported
})

var configValues = json.JoinUnmarshalers(rejectNull, json.UnmarshalFunc(decodeTokenCount))

// JSON Schema accepts integer-valued numbers like 4e5. Check them without
// rounding a fractional token count to an integer.
func decodeTokenCount(data []byte, count *int) error {
	number, ok := new(big.Rat).SetString(string(data))
	if !ok || !number.IsInt() || !number.Num().IsUint64() || number.Num().Uint64() > math.MaxInt {
		return errors.New("invalid token count")
	}
	*count = int(number.Num().Uint64())
	return nil
}

func Load(reader io.Reader) (*Config, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, errors.New("cannot read config file")
	}

	var document struct {
		Config
		Schema string `json:"$schema"`
	}
	document.Feishu.Domain = "feishu"
	// GPT-5.4 defaults; deployment names alone don't tell us model capacity.
	document.LLM.ContextWindow = 1_050_000
	document.LLM.MaxOutputTokens = 128_000
	if err := json.Unmarshal(data, &document, json.RejectUnknownMembers(true), json.WithUnmarshalers(configValues)); err != nil {
		return nil, errors.New("invalid config JSON: check field names, types and duplicate keys")
	}
	if err := document.validate(); err != nil {
		return nil, err
	}
	return &document.Config, nil
}

func (cfg *Config) validate() error {
	if strings.TrimSpace(cfg.Feishu.AppID) == "" || !cfg.Feishu.AppSecret.valid() {
		return errors.New("feishu.app_id and feishu.app_secret are required")
	}
	if cfg.Feishu.Domain != "feishu" && cfg.Feishu.Domain != "lark" {
		return errors.New("feishu.domain must be feishu or lark")
	}
	if err := cfg.LLM.Validate(); err != nil {
		return err
	}
	if key := cfg.Search.TavilyAPIKey; key != "" && !key.valid() {
		return errors.New("invalid search.tavily_api_key")
	}
	if image := cfg.ImageGen; image != nil {
		if strings.TrimSpace(image.Deployment) == "" || !image.APIKey.valid() {
			return errors.New("image_gen.deployment and image_gen.api_key are required")
		}
		image.Endpoint = normalizeEndpoint(image.Endpoint, true)
		if image.Endpoint == "" {
			return errors.New("image_gen.endpoint must be an HTTPS Azure OpenAI origin or v1 URL")
		}
	}
	return nil
}

// Validate checks the model settings and normalizes the trusted v1 endpoint.
func (cfg *LLM) Validate() error {
	if strings.TrimSpace(cfg.Model) == "" || !cfg.APIKey.valid() {
		return errors.New("llm.model and llm.api_key are required")
	}
	cfg.Endpoint = normalizeEndpoint(cfg.Endpoint, false)
	if cfg.Endpoint == "" {
		return errors.New("llm.endpoint must be an HTTPS Azure OpenAI or OpenAI v1 URL")
	}
	switch cfg.ReasoningEffort {
	case "", "low", "medium", "high", "xhigh":
	default:
		return errors.New("invalid llm.reasoning_effort")
	}
	if cfg.MaxOutputTokens <= 0 || cfg.ContextWindow <= cfg.MaxOutputTokens {
		return errors.New("llm.max_output_tokens must be positive and less than llm.context_window")
	}
	return nil
}

var azureHost = regexp.MustCompile(`^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)*(?:openai|services\.ai|cognitiveservices)\.azure\.com$`)

func normalizeEndpoint(raw string, image bool) string {
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Scheme != "https" || endpoint.User != nil || strings.ContainsAny(raw, "?#") {
		return ""
	}
	if strings.ContainsFunc(endpoint.Host, func(char rune) bool { return char > unicode.MaxASCII }) {
		return ""
	}
	host := strings.ToLower(endpoint.Host)
	path := strings.TrimSuffix(endpoint.EscapedPath(), "/")
	azure := len(host) <= 253 && azureHost.MatchString(host)
	if image {
		if azure && (path == "" || path == "/openai/v1") {
			return "https://" + host
		}
	} else if (azure && path == "/openai/v1") || (host == "api.openai.com" && path == "/v1") {
		return "https://" + host + path
	}
	return ""
}
