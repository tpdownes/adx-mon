package cluster

import (
	"math/rand/v2"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/adx-mon/metrics"
)

type transferConnectionPools struct {
	interval  time.Duration
	newClient func() *http.Client

	mu         sync.Mutex
	byEndpoint map[string]*transferConnectionPool
}

type transferConnectionPool struct {
	client    *http.Client
	expiresAt time.Time
	retired   atomic.Bool
}

func (p *transferConnectionPools) get(endpoint string, now time.Time) *transferConnectionPool {
	p.mu.Lock()
	old := p.byEndpoint[endpoint]
	if old != nil && now.Before(old.expiresAt) {
		p.mu.Unlock()
		return old
	}

	// Draw independently for the first pool and every replacement so collectors
	// that start together do not rotate together.
	pool := &transferConnectionPool{
		client:    p.newClient(),
		expiresAt: now.Add(p.interval / 2).Add(time.Duration(rand.Int64N(int64(p.interval)))),
	}
	p.byEndpoint[endpoint] = pool
	p.mu.Unlock()

	if old != nil {
		old.retire()
		metrics.CollectorTransferPoolRotations.Inc()
	}
	return pool
}

func (p *transferConnectionPools) close() {
	p.mu.Lock()
	pools := p.byEndpoint
	p.byEndpoint = make(map[string]*transferConnectionPool)
	p.mu.Unlock()
	for _, pool := range pools {
		pool.retire()
	}
}

func (p *transferConnectionPool) retire() {
	p.retired.Store(true)
	p.client.CloseIdleConnections()
}

// An upload may have selected this pool before rotation and started its HTTP
// request afterward. Close connections that become idle when its body closes.
func (p *transferConnectionPool) closeIfRetired() {
	if p.retired.Load() {
		p.client.CloseIdleConnections()
	}
}

func observeTransferConnection(req *http.Request) *http.Request {
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			metrics.CollectorTransferConnections.WithLabelValues(strconv.FormatBool(info.Reused)).Inc()
		},
	}
	return req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
}
