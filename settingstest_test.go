package sdk_test

import (
	"context"
	"errors"
	"testing"

	sdk "github.com/nginxui/plugin-sdk-go"
	"github.com/nginxui/plugin-sdk-go/protocol"
)

func TestSettingsTestReachesTheHandlerWithoutConfiguring(t *testing.T) {
	configured := make(chan map[string]any, 1)
	h := newHarness(t, sdk.Plugin{
		DNS01: newRecorder(),
		Configure: func(_ context.Context, settings map[string]any) error {
			configured <- settings
			return nil
		},
		TestSettings: func(ctx context.Context, settings map[string]any) (protocol.SettingsTestResult, error) {
			if settings["url"] == "" {
				return protocol.SettingsTestResult{}, &protocol.Error{Code: protocol.CodeInvalidConfig, Message: "url is required",
					Data: protocol.InvalidConfigData{Field: "url"}}
			}
			return protocol.SettingsTestResult{OK: true, Message: "reached " + settings["url"].(string)}, nil
		},
	})
	h.initialize(t)

	var res protocol.SettingsTestResult
	params := protocol.SettingsTestParams{Settings: map[string]any{"url": "https://example.com", "token": "t"}}
	if err := h.host.Call(t.Context(), protocol.MethodSettingsTest, params, &res); err != nil {
		t.Fatalf("settings test: %v", err)
	}
	if !res.OK || res.Message != "reached https://example.com" {
		t.Fatalf("result = %+v", res)
	}

	err := h.host.Call(t.Context(), protocol.MethodSettingsTest, protocol.SettingsTestParams{Settings: map[string]any{"url": ""}}, &res)
	var perr *protocol.Error
	if !errors.As(err, &perr) || perr.Code != protocol.CodeInvalidConfig {
		t.Fatalf("err = %v, want invalid config", err)
	}

	select {
	case got := <-configured:
		t.Fatalf("a settings test must not configure the plugin, got %v", got)
	default:
	}
}

func TestSettingsTestIsMethodNotFoundWithoutAHandler(t *testing.T) {
	h := newHarness(t, sdk.Plugin{DNS01: newRecorder()})
	h.initialize(t)

	err := h.host.Call(t.Context(), protocol.MethodSettingsTest, protocol.SettingsTestParams{}, nil)
	var perr *protocol.Error
	if !errors.As(err, &perr) || perr.Code != protocol.CodeMethodNotFound {
		t.Fatalf("err = %v, want method not found", err)
	}
}
