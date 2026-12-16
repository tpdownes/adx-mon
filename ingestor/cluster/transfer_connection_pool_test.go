package cluster

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTransferConnectionPoolsRotateIndependently(t *testing.T) {
	client, err := NewClient(ClientOpts{TransferConnectionTurnover: 2 * time.Minute})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	now := time.Now()
	first := client.turnover.get("https://first.example", now)
	require.GreaterOrEqual(t, first.expiresAt.Sub(now), time.Minute)
	require.Less(t, first.expiresAt.Sub(now), 3*time.Minute)

	second := client.turnover.get("https://second.example", first.expiresAt.Add(-time.Second))
	require.NotSame(t, first.client, second.client)
	require.Same(t, first, client.turnover.get("https://first.example", first.expiresAt.Add(-time.Second)))

	replacement := client.turnover.get("https://first.example", first.expiresAt)
	require.NotSame(t, first.client, replacement.client)
	require.True(t, first.retired.Load())
	require.Same(t, second, client.turnover.get("https://second.example", first.expiresAt))
	require.False(t, second.retired.Load())
}

func TestTransferConnectionTurnoverPreservesInFlightUpload(t *testing.T) {
	oldStarted := make(chan string, 1)
	newStarted := make(chan string, 1)
	finish := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("filename") {
		case "old":
			oldStarted <- r.RemoteAddr
			select {
			case <-finish:
			case <-r.Context().Done():
				return
			}
		case "new":
			newStarted <- r.RemoteAddr
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "wal" {
			http.Error(w, fmt.Sprintf("unexpected transfer body %q: %v", body, err), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := NewClient(ClientOpts{
		TransferConnectionTurnover: 2 * time.Minute,
		MaxConnsPerHost:            1,
		DisableGzip:                true,
	})
	require.NoError(t, err)
	defer client.Close()

	result := make(chan error, 1)
	go func() { result <- client.Write(ctx, server.URL, "old", strings.NewReader("wal")) }()
	var oldAddr string
	select {
	case oldAddr = <-oldStarted:
	case <-ctx.Done():
		t.Fatal("original WAL request did not start")
	}

	client.turnover.mu.Lock()
	client.turnover.byEndpoint[server.URL].expiresAt = time.Now()
	client.turnover.mu.Unlock()

	require.NoError(t, client.Write(ctx, server.URL, "new", strings.NewReader("wal")))
	require.NotEqual(t, oldAddr, <-newStarted)
	close(finish)
	require.NoError(t, <-result)
}
