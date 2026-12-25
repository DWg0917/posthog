package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadinessAndBadRequestsNeverCallProvider(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("unexpected provider request")
	}))
	defer upstream.Close()
	g := gateway{token: "internal", key: "provider", model: "local-test", endpoint: upstream.URL, client: upstream.Client()}
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/_readyz", "", http.StatusNoContent},
		{"GET", "/v1/chat/completions", "", http.StatusNotFound},
		{"POST", "/v1/chat/completions", `{"messages":null}`, http.StatusBadRequest},
		{"POST", "/v1/chat/completions", `{"messages":"invalid"}`, http.StatusBadRequest},
		{"POST", "/v1/chat/completions", `{}`, http.StatusBadRequest},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if tc.method == "POST" {
			req.Header.Set("Authorization", "Bearer internal")
		}
		out := httptest.NewRecorder()
		g.ServeHTTP(out, req)
		if out.Code != tc.want {
			t.Errorf("%s %s returned %d, want %d", tc.method, tc.path, out.Code, tc.want)
		}
	}
}

func TestManagedRouteLocksEndpointCredentialModelAndThinking(t *testing.T) {
	values := map[string]string{"PROVIDER_KEY": "primary-test", "QWEN_PROVIDER_KEY": "alternate-test", "GATEWAY_TOKEN": "internal"}
	env := func(k string) string { return values[k] }
	for _, entry := range []string{"invalid", "qwen:one,qwen:one", "deepseek:", "qwen:../../model", "external:one", "zhipu:missing-key", "qwen:example secrets", "deepseek:q,"} {
		if _, err := destinations("deepseek", "disabled", entry, env); err == nil {
			t.Errorf("accepted invalid entry %q", entry)
		}
	}
	routes, err := destinations("deepseek", "disabled", "deepseek:extra,qwen:alternate", env)
	if err != nil {
		t.Fatal(err)
	}
	if routes["deepseek:extra"].key != "primary-test" || routes["qwen:alternate"].endpoint != providers["qwen"] {
		t.Fatal("unexpected route selection")
	}
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var payload map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
			return
		}
		if r.Header.Get("Authorization") != "Bearer alternate-test" || string(payload["model"]) != "\"alternate\"" || string(payload["enable_thinking"]) != "false" || payload["metadata"] != nil {
			t.Error("provider request did not use the registered settings")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	route := routes["qwen:alternate"]
	route.endpoint = upstream.URL
	routes["qwen:alternate"] = route
	g := gateway{token: "internal", client: upstream.Client(), routes: routes, endpoint: upstream.URL}
	for _, tc := range []struct {
		model  string
		status int
	}{
		{"managed:qwen:alternate", http.StatusOK},
		{"managed:qwen:removed", http.StatusBadRequest},
		{"managed:external:other", http.StatusBadRequest},
	} {
		data, err := json.Marshal(map[string]any{"model": tc.model, "messages": []string{}, "metadata": "discard", "enable_thinking": true})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(string(data)))
		req.Header.Set("Authorization", "Bearer internal")
		out := httptest.NewRecorder()
		g.ServeHTTP(out, req)
		if out.Code != tc.status {
			t.Errorf("response %d, want %d", out.Code, tc.status)
		}
	}
	if calls != 1 {
		t.Errorf("got %d requests, want 1", calls)
	}
}

func TestProviderErrorsAreRedacted(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusTooManyRequests, http.StatusBadGateway} {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Provider-Details", "private")
			http.Error(w, "private", status)
		}))
		g := gateway{token: "local", key: "provider", model: "local-test", endpoint: upstream.URL, client: upstream.Client()}
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"messages":[]}`))
		req.Header.Set("Authorization", "Bearer local")
		out := httptest.NewRecorder()
		g.ServeHTTP(out, req)
		upstream.Close()
		want := status
		if status < 400 {
			want = http.StatusBadGateway
		}
		if out.Code != want || strings.Contains(out.Body.String(), "private") || out.Header().Get("X-Provider-Details") != "" {
			t.Error("unexpected error response")
		}
	}
}

func TestThinkingOptions(t *testing.T) {
	for _, tc := range []struct {
		provider, mode, expected string
	}{
		{"qwen", "enabled", `{"enable_thinking":true}`},
		{"qwen", "disabled", `{"enable_thinking":false}`},
		{"deepseek", "enabled", `{"thinking":{"type":"enabled"}}`},
		{"deepseek", "disabled", `{"thinking":{"type":"disabled"}}`},
		{"zhipu", "enabled", `{"thinking":{"type":"enabled"}}`},
		{"zhipu", "disabled", `{"thinking":{"type":"disabled"}}`},
	} {
		t.Run(tc.provider+"/"+tc.mode, func(t *testing.T) {
			opts, err := thinkingOptions(tc.provider, tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var payload map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Error(err)
					return
				}
				if string(payload["model"]) != `"fixed"` || string(payload["messages"]) != "[]" {
					t.Error("unexpected model or messages")
				}
				delete(payload, "model")
				delete(payload, "messages")
				body, err := json.Marshal(payload)
				if err != nil || string(body) != tc.expected {
					t.Errorf("provider options got %s, want %s", body, tc.expected)
				}
				w.Write([]byte("{}"))
			}))
			defer upstream.Close()
			g := gateway{token: "local", key: "provider", model: "fixed", endpoint: upstream.URL, client: upstream.Client(), thinking: opts}
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"messages":[],"thinking":{"type":"invalid"},"reasoning_effort":"high","enable_thinking":true,"chat_template_kwargs":{"enable_thinking":true}}`))
			req.Header.Set("Authorization", "Bearer local")
			out := httptest.NewRecorder()
			g.ServeHTTP(out, req)
			if out.Code != http.StatusOK || out.Body.String() != "{}" {
				t.Fatal("provider response did not reach client")
			}
		})
	}
}

func TestTemplateOptionsArePreservedOutsideThinkingMode(t *testing.T) {
	original := json.RawMessage(`{"enable_thinking":true,"thinking":{"type":"enabled"},"reasoning_effort":"high","custom_option":"example"}`)
	payload := map[string]json.RawMessage{"chat_template_kwargs": original}
	if err := applyThinking(payload, nil); err != nil || string(payload["chat_template_kwargs"]) != string(original) {
		t.Fatal("provider defaults must preserve caller options")
	}
	options, err := thinkingOptions("qwen", "disabled")
	if err != nil {
		t.Fatal(err)
	}
	if err := applyThinking(payload, options); err != nil {
		t.Fatal(err)
	}
	if string(payload["enable_thinking"]) != "false" || string(payload["chat_template_kwargs"]) != `{"custom_option":"example"}` {
		t.Fatal("an explicit mode must replace only conflicting options")
	}
	payload["chat_template_kwargs"] = json.RawMessage(`["invalid"]`)
	if err := applyThinking(payload, options); err == nil {
		t.Fatal("malformed template options accepted")
	}
}

func TestUnspecifiedAndInvalidThinkingOptions(t *testing.T) {
	if options, err := thinkingOptions("zhipu", ""); err != nil || len(options) != 0 {
		t.Fatal("model default was overridden")
	}
	if _, err := thinkingOptions("qwen", "unsupported"); err == nil {
		t.Fatal("invalid thinking mode accepted")
	}
	if _, err := thinkingOptions("unknown", "enabled"); err == nil {
		t.Fatal("unknown model provider accepted")
	}
}

func TestChat(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if json.NewDecoder(r.Body).Decode(&body) != nil || body["model"] != "local-test" || body["stream"] != true || body["user"] != nil || body["metadata"] != nil || body["safety_identifier"] != nil || body["prompt_cache_key"] != nil || r.Header.Get("Authorization") != "Bearer provider" || r.Header.Get("X-PostHog-Properties") != "" {
			t.Error("unexpected upstream payload or headers")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte("data: abc\n\n"))
		w.(http.Flusher).Flush()
		w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer upstream.Close()
	server := httptest.NewServer(gateway{token: "local", key: "provider", model: "local-test", endpoint: upstream.URL, client: upstream.Client()})
	defer server.Close()
	for _, tc := range []struct {
		path, token string
		status      int
	}{{"/v1/chat/completions", "invalid", 401}, {"/v1/responses", "local", 404}, {"/v1/chat/completions", "local", 200}} {
		req, _ := http.NewRequest("POST", server.URL+tc.path, strings.NewReader(`{"model":"external","messages":[],"user":"example","metadata":{"thread":1},"safety_identifier":"test","prompt_cache_key":"test","stream":true}`))
		req.Header.Set("Authorization", "Bearer "+tc.token)
		req.Header.Set("X-PostHog-Properties", "private")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		result, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status || tc.status == 200 && string(result) != "data: abc\n\ndata: [DONE]\n\n" {
			t.Fatal("invalid chat response")
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestOpenAIChat(t *testing.T) {
	const stream = "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\ndata: [DONE]\n\n"
	for _, tc := range []struct {
		name, primary, model, limits, expected string
	}{
		{"primary", "openai", "caller-model", `"max_tokens":32`, "32"},
		{"alternate", "qwen", "managed:openai:gpt-4.1-mini", `"max_tokens":99,"max_completion_tokens":16`, "16"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := map[string]string{"PROVIDER_KEY": "synthetic-primary", "OPENAI_PROVIDER_KEY": "synthetic-alternate", "GATEWAY_TOKEN": "internal"}
			env := func(k string) string { return values[k] }
			routes, err := destinations(tc.primary, "", "openai:gpt-4.1-mini", env)
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.String() != "https://api.openai.com/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer synthetic-"+tc.name || r.Header.Get("X-PostHog-Properties") != "" {
					t.Error("unexpected OpenAI destination or headers")
				}
				var payload map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Fatal(err)
				}
				if string(payload["model"]) != `"gpt-4.1-mini"` || string(payload["store"]) != "false" || string(payload["stream"]) != "true" || string(payload["max_completion_tokens"]) != tc.expected || string(payload["messages"]) != `[{"role":"user","content":"你好"}]` || len(payload) != 5 {
					t.Error("unexpected OpenAI request fields")
				}
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(stream))}, nil
			})}
			g := gateway{routes: routes, token: "internal", key: values["PROVIDER_KEY"], model: "gpt-4.1-mini", endpoint: providers[tc.primary], client: client}
			data := `{"model":"` + tc.model + `","messages":[{"role":"user","content":"你好"}],"store":true,"stream":true,"user":"test","metadata":{},"thinking":{},"chat_template_kwargs":{},"enable_thinking":true,` + tc.limits + `}`
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(data))
			req.Header.Set("Authorization", "Bearer internal")
			req.Header.Set("X-PostHog-Properties", "private")
			out := httptest.NewRecorder()
			g.ServeHTTP(out, req)
			if calls != 1 || out.Code != http.StatusOK || !out.Flushed || out.Body.String() != stream || out.Header().Get("Content-Type") != "text/event-stream" {
				t.Error("expected one streamed OpenAI response")
			}
		})
	}
}
