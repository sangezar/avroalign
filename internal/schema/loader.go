package schema

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/hashicorp/go-retryablehttp"
)

type Loader struct {
	inline string
	srURL  string
	subj   string
	ver    string
	ttl    time.Duration

	cl  *retryablehttp.Client
	mu  sync.RWMutex
	sch avro.Schema
	exp time.Time
}

func New(inline, srURL, subject, version string, ttl time.Duration) *Loader {
	cl := retryablehttp.NewClient()
	cl.RetryMax = 3

	cl.Logger = log.New(io.Discard, "", 0)
	cl.RequestLogHook = nil
	cl.ResponseLogHook = nil
	return &Loader{
		inline: inline,
		srURL:  srURL,
		subj:   subject,
		ver:    version,
		ttl:    ttl,
		cl:     cl,
	}
}

func (l *Loader) Get(ctx context.Context) (avro.Schema, error) {
	// inline configuration
	if l.inline != "" {
		l.mu.RLock()
		s := l.sch
		l.mu.RUnlock()
		if s != nil {
			return s, nil
		}
		parsed, err := avro.Parse(l.inline)
		if err != nil {
			return nil, fmt.Errorf("parse inline schema: %w", err)
		}
		l.mu.Lock()
		l.sch = parsed
		l.exp = time.Now().Add(l.ttl)
		l.mu.Unlock()
		return parsed, nil
	}

	// cache
	l.mu.RLock()
	if l.sch != nil && time.Now().Before(l.exp) {
		s := l.sch
		l.mu.RUnlock()
		return s, nil
	}
	l.mu.RUnlock()

	// fetch from Schema Registry
	url := fmt.Sprintf("%s/subjects/%s/versions/%s", l.srURL, l.subj, l.ver)
	req, _ := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := l.cl.Do(req)
	if err != nil {
		return nil, fmt.Errorf("schema registry request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("schema registry %d: %s", resp.StatusCode, string(b))
	}

	var rr struct {
		Schema string `json:"schema"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rr); err != nil {
		return nil, err
	}
	parsed, err := avro.Parse(rr.Schema)
	if err != nil {
		return nil, fmt.Errorf("parse registry schema: %w", err)
	}

	l.mu.Lock()
	l.sch = parsed
	l.exp = time.Now().Add(l.ttl)
	l.mu.Unlock()
	return parsed, nil
}
