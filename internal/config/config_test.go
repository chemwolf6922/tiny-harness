package config

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/iotest"
)

const minimal = `{
	"feishu":{"app_id":"fixture","app_secret":"secret-feishu"},
	"llm":{"endpoint":"https://api.openai.com/v1","api_key":"secret-llm","model":"test"}
}`

func TestLoadMinimal(t *testing.T) {
	cfg, err := Load(strings.NewReader(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Feishu.Domain != "feishu" || cfg.LLM.ContextWindow != 1_050_000 || cfg.LLM.MaxOutputTokens != 128_000 {
		t.Error("missing defaults")
	}
	if cfg.Feishu.AppID != "fixture" || cfg.Feishu.AppSecret != "secret-feishu" || cfg.LLM.APIKey != "secret-llm" || cfg.LLM.Model != "test" {
		t.Error("missing required settings")
	}
	if cfg.LLM.ReasoningEffort != "" || cfg.Search.TavilyAPIKey != "" || cfg.ImageGen != nil {
		t.Error("optional features must be disabled by default")
	}
}

const full = `{
	"$schema":"./config.schema.json",
	"feishu":{"domain":"lark","app_id":"fixture","app_secret":"secret-feishu"},
	"llm":{"endpoint":"https://Chat.Services.AI.Azure.com/openai/v1/","api_key":"secret-llm","model":"test",
		"context_window":65536,"max_output_tokens":32768,"reasoning_effort":"xhigh"},
	"search":{"tavily_api_key":"secret-search"},
	"image_gen":{"endpoint":"https://Img.openai.azure.com/openai/v1/","deployment":"test-image","api_key":"secret-image"}
}`

func TestLoadFull(t *testing.T) {
	cfg, err := Load(strings.NewReader(full))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Feishu.Domain != "lark" || cfg.LLM.Endpoint != "https://chat.services.ai.azure.com/openai/v1" || cfg.LLM.ReasoningEffort != "xhigh" {
		t.Error("incorrect domain or chat settings")
	}
	if cfg.LLM.ContextWindow != 65_536 || cfg.LLM.MaxOutputTokens != 32_768 || cfg.Search.TavilyAPIKey != "secret-search" {
		t.Error("missing token or search overrides")
	}
	if cfg.ImageGen == nil || cfg.ImageGen.Endpoint != "https://img.openai.azure.com" || cfg.ImageGen.APIKey != "secret-image" || cfg.ImageGen.Deployment != "test-image" {
		t.Error("incorrect image settings")
	}
}

func TestIntegerTokenCounts(t *testing.T) {
	input := strings.NewReplacer("65536", "4e5", "32768", "128000.0").Replace(full)
	cfg, err := Load(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LLM.ContextWindow != 400_000 || cfg.LLM.MaxOutputTokens != 128_000 {
		t.Error("incorrect integer-valued token counts")
	}
}

func TestLoadStrict(t *testing.T) {
	for _, extra := range []string{
		`"secret-unknown":true`, `"Feishu":{}`, `"llm":{}`, `"search":{"unknown":0}`,
		`"image_gen":null`, `"search":null`, `"$schema":null`, `"search":{"tavily_api_key":null}`,
		`"image_gen":{}`, `"search":{"tavily_api_key":false}`,
	} {
		input := strings.Replace(minimal, "{", "{"+extra+",", 1)
		checkRejected(t, input)
	}
	for _, input := range []string{"", `{}`, `null`, minimal + ` {}`, minimal + `secret-trailing`, `{"secret-broken":`} {
		checkRejected(t, input)
	}
}

func checkRejected(t *testing.T, input string) {
	t.Helper()
	cfg, err := Load(strings.NewReader(input))
	if cfg != nil || err == nil {
		t.Error("expected an error and no partial configuration")
	} else if strings.Contains(err.Error(), "secret-") {
		t.Error("configuration error leaked input")
	}
}

func TestInvalidFields(t *testing.T) {
	for _, test := range []struct{ name, before, after string }{
		{"app ID", `"fixture"`, `" "`},
		{"app secret", `"secret-feishu"`, `""`},
		{"domain", `"lark"`, `"secret-invalid"`},
		{"model", `"test"`, `""`},
		{"chat key", `"secret-llm"`, `"secret-llm\n"`},
		{"chat URL", `https://Chat.Services.AI.Azure.com/openai/v1/`, `https://secret-query@api.openai.com/v1`},
		{"effort", `"xhigh"`, `"secret-bad"`},
		{"zero window", `65536`, `0`},
		{"no prompt budget", `65536`, `32768`},
		{"output exceeds context", `65536`, `32767`},
		{"negative window", `65536`, `-9223372036854775808`},
		{"quoted window", `65536`, `"65536"`},
		{"fractional window", `65536`, `65536.00000000000000001`},
		{"out of range", `65536`, `9223372036854775808`},
		{"zero output", `32768`, `0`},
		{"negative output", `32768`, `-1`},
		{"search key", `"secret-search"`, `" "`},
		{"image key", `,"api_key":"secret-image"`, ``},
		{"image deployment", `"test-image"`, `""`},
		{"image endpoint", `https://Img.openai.azure.com/openai/v1/`, `https://api.openai.com/v1`},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkRejected(t, strings.Replace(full, test.before, test.after, 1))
		})
	}
}

func TestEndpoints(t *testing.T) {
	const azure = "https://example.cognitiveservices.azure.com"
	const openAI = "https://api.openai.com/v1"
	for _, test := range []struct{ input, chat, image string }{
		{openAI + "/", openAI, ""},
		{azure, "", azure},
		{azure + "/", "", azure},
		{azure + "/openai/v1", azure + "/openai/v1", azure},
		{"http://api.openai.com/v1", "", ""},
		{"https://api.openai.com:8443/v1", "", ""},
		{"https://ap\u0130.openai.com/v1", "", ""},
		{"https://sub.api.openai.com/v1", "", ""},
		{"https://notopenai.azure.com/openai/v1", "", ""},
		{"https://test.openai.azure.com.example.org/openai/v1", "", ""},
		{"https://test..openai.azure.com/openai/v1", "", ""},
		{"https://user@api.openai.com/v1", "", ""},
		{azure + "/openai/deployments/model", "", ""},
		{azure + "/openai%2fv1", "", ""},
		{openAI + "//", "", ""},
		{openAI + "?", "", ""},
		{openAI + "#", "", ""},
		{azure + "?query=value", "", ""},
		{azure + "#fragment", "", ""},
	} {
		if got := normalizeEndpoint(test.input, false); got != test.chat {
			t.Errorf("chat %q: got %q, want %q", test.input, got, test.chat)
		}
		if got := normalizeEndpoint(test.input, true); got != test.image {
			t.Errorf("image %q: got %q, want %q", test.input, got, test.image)
		}
	}
}

func TestLoadLargeConfigWithSmallPromptBudget(t *testing.T) {
	input := strings.NewReplacer("65536", "2", "32768", "1").Replace(full) + strings.Repeat(" ", 1<<20)
	cfg, err := Load(strings.NewReader(input))
	if err != nil || cfg.LLM.ContextWindow != 2 || cfg.LLM.MaxOutputTokens != 1 {
		t.Fatalf("expected one input and one output token: %v", err)
	}
	checkRejected(t, input+`{}`)
}

func TestConfigReadError(t *testing.T) {
	if cfg, err := Load(iotest.ErrReader(errors.New("secret-read"))); err == nil || cfg != nil || strings.Contains(err.Error(), "secret-") {
		t.Error("expected sanitized read error")
	}
	if cfg, err := Load(iotest.DataErrReader(iotest.TimeoutReader(strings.NewReader(minimal)))); err == nil || cfg != nil {
		t.Error("accepted a read failure delivered with the last bytes of valid JSON")
	}
}

func TestSecretRedaction(t *testing.T) {
	cfg, err := Load(strings.NewReader(full))
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	fmt.Fprintf(&logs, "%+v %#v %s", *cfg, *cfg.ImageGen, cfg.LLM.APIKey)
	for _, handler := range []slog.Handler{slog.NewJSONHandler(&logs, nil), slog.NewTextHandler(&logs, nil)} {
		slog.New(handler).Info("fixture", "config", cfg, "api_key", cfg.LLM.APIKey)
	}
	if strings.Contains(logs.String(), "secret-") || !strings.Contains(logs.String(), "[redacted]") {
		t.Error("formatted or logged credentials were not redacted")
	}
}
