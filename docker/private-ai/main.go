package main

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
)

var providers = map[string]string{
	"openai":   "https://api.openai.com/v1/chat/completions",
	"deepseek": "https://api.deepseek.com/chat/completions",
	"qwen":     "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions",
	"zhipu":    "https://open.bigmodel.cn/api/paas/v4/chat/completions",
}

type gateway struct {
	token, key, model, endpoint string
	client                      *http.Client
	thinking                    map[string]json.RawMessage
	routes                      map[string]destination
}

type destination struct {
	endpoint, key, model string
	thinking             map[string]json.RawMessage
}

var routeModel = regexp.MustCompile("^[A-Za-z0-9_.-]{1,96}$")

func destinations(primary, mode, configured string, getenv func(string) string) (map[string]destination, error) {
	routes := make(map[string]destination)
	if configured == "" {
		return routes, nil
	}
	names := strings.Split(configured, ",")
	if len(names) > 32 {
		return nil, errors.New("Too many AI routes")
	}
	for _, name := range names {
		provider, model, ok := strings.Cut(name, ":")
		endpoint := providers[provider]
		if _, exists := routes[name]; !ok || exists || endpoint == "" || !routeModel.MatchString(model) {
			return nil, errors.New("Invalid AI route")
		}
		key := getenv("PROVIDER_KEY")
		if provider != primary {
			key = getenv(strings.ToUpper(provider) + "_PROVIDER_KEY")
		}
		if key == "" || key == getenv("GATEWAY_TOKEN") {
			return nil, errors.New("Configure a distinct provider key for each AI route")
		}
		options, err := thinkingOptions(provider, mode)
		if err != nil {
			return nil, err
		}
		routes[name] = destination{endpoint: endpoint, key: key, model: model, thinking: options}
	}
	return routes, nil
}

func (g gateway) selectDestination(raw json.RawMessage) (destination, bool) {
	var model string
	if len(raw) != 0 && json.Unmarshal(raw, &model) != nil {
		return destination{}, false
	}
	if name, managed := strings.CutPrefix(model, "managed:"); managed {
		route, ok := g.routes[name]
		return route, ok
	}
	return destination{endpoint: g.endpoint, key: g.key, model: g.model, thinking: g.thinking}, true
}

func thinkingOptions(provider, mode string) (map[string]json.RawMessage, error) {
	if mode == "" {
		return nil, nil
	}
	if mode != "enabled" && mode != "disabled" {
		return nil, errors.New("THINKING_MODE must be enabled or disabled")
	}
	switch provider {
	case "openai":
		return nil, errors.New("Omit THINKING_MODE for OpenAI")
	case "qwen":
		flag, err := json.Marshal(mode == "enabled")
		return map[string]json.RawMessage{"enable_thinking": flag}, err
	case "deepseek", "zhipu":
		options, err := json.Marshal(map[string]string{"type": mode})
		return map[string]json.RawMessage{"thinking": options}, err
	default:
		return nil, errors.New("Unknown model provider")
	}
}

func applyThinking(payload, options map[string]json.RawMessage) error {
	if len(options) == 0 {
		return nil
	}
	for _, key := range []string{"reasoning_effort", "enable_thinking", "thinking"} {
		delete(payload, key)
	}
	if raw, ok := payload["chat_template_kwargs"]; ok {
		var template map[string]json.RawMessage
		if err := json.Unmarshal(raw, &template); err != nil {
			return err
		}
		delete(template, "enable_thinking")
		delete(template, "thinking")
		delete(template, "reasoning_effort")
		if len(template) == 0 {
			delete(payload, "chat_template_kwargs")
		} else {
			encoded, err := json.Marshal(template)
			if err != nil {
				return err
			}
			payload["chat_template_kwargs"] = encoded
		}
	}
	for key, value := range options {
		payload[key] = value
	}
	return nil
}

func applyOpenAIOptions(payload map[string]json.RawMessage) {
	for _, key := range []string{"thinking", "enable_thinking", "chat_template_kwargs"} {
		delete(payload, key)
	}
	payload["store"] = json.RawMessage("false")
	if limit, ok := payload["max_tokens"]; ok {
		if _, exists := payload["max_completion_tokens"]; !exists {
			payload["max_completion_tokens"] = limit
		}
		delete(payload, "max_tokens")
	}
}

func healthcheck() bool {
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://127.0.0.1:8080/_readyz")
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent
}

func (g gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/_readyz" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" {
		http.NotFound(w, r)
		return
	}
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+g.token)) != 1 {
		w.WriteHeader(401)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<20))
	if err != nil {
		w.WriteHeader(413)
		return
	}
	var payload map[string]json.RawMessage
	if json.Unmarshal(body, &payload) != nil || !bytes.HasPrefix(bytes.TrimSpace(payload["messages"]), []byte("[")) {
		w.WriteHeader(400)
		return
	}
	dest, ok := g.selectDestination(payload["model"])
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	payload["model"], _ = json.Marshal(dest.model)
	delete(payload, "user")
	delete(payload, "metadata")
	delete(payload, "safety_identifier")
	delete(payload, "prompt_cache_key")
	if err := applyThinking(payload, dest.thinking); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if dest.endpoint == providers["openai"] {
		applyOpenAIOptions(payload)
	}
	body, err = json.Marshal(payload)
	if err != nil {
		w.WriteHeader(400)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), "POST", dest.endpoint, bytes.NewReader(body))
	if err != nil {
		w.WriteHeader(500)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+dest.key)
	resp, err := g.client.Do(req)
	if err != nil {
		w.WriteHeader(502)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		status := resp.StatusCode
		if status < 400 {
			status = 502
		}
		http.Error(w, "Model provider request failed", status)
		return
	}
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	buf := make([]byte, 32768)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if _, e := w.Write(buf[:n]); e != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		if err != nil {
			return
		}
	}
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--healthcheck" {
		if !healthcheck() {
			os.Exit(1)
		}
		return
	}
	provider := os.Getenv("PROVIDER")
	options, err := thinkingOptions(provider, os.Getenv("THINKING_MODE"))
	if err != nil {
		log.Fatal(err)
	}
	routes, err := destinations(provider, os.Getenv("THINKING_MODE"), os.Getenv("SELF_MANAGED_AI_ROUTES"), os.Getenv)
	if err != nil {
		log.Fatal(err)
	}
	g := gateway{routes: routes, token: os.Getenv("GATEWAY_TOKEN"), key: os.Getenv("PROVIDER_KEY"), model: os.Getenv("MODEL"), endpoint: providers[provider], thinking: options,
		client: &http.Client{Timeout: 5 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if len(g.token) < 32 || g.key == "" || g.key == g.token || strings.HasPrefix(g.model, "managed:") || g.model == "" || g.endpoint == "" {
		log.Fatal("Configure the provider, model, API key and gateway token")
	}
	server := http.Server{Addr: ":8080", Handler: g, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second, WriteTimeout: 6 * time.Minute}
	log.Fatal(server.ListenAndServe())
}
