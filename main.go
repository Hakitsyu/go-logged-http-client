package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"time"
)

type Record struct {
	Url       string          `json:"url"`
	Err       string          `json:"error,omitempty"`
	Request   *RequestRecord  `json:"request"`
	Response  *ResponseRecord `json:"response"`
	CreatedAt time.Time       `json:"createdAt"`
}

type RequestRecord struct {
	Method        string              `json:"method"`
	Headers       map[string][]string `json:"headers"`
	ContentLength int64               `json:"contentLength"`
}

type ResponseRecord struct {
	StatusCode    int                 `json:"statusCode"`
	Headers       map[string][]string `json:"headers"`
	ContentLength int64               `json:"contentLength"`
}

type RecordStore interface {
	Save(record *Record)
}

type InMemoryRecordStore struct {
	buffer []Record
	mu     sync.Mutex
}

func (s *InMemoryRecordStore) Save(record *Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buffer = append(s.buffer, *record)
}

func (s *InMemoryRecordStore) Read() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Record, len(s.buffer))
	copy(out, s.buffer)
	return out
}

type InMemoryRecordStorePrinter struct {
	store    *InMemoryRecordStore
	interval time.Duration

	mu     sync.Mutex
	cancel context.CancelFunc
}

func (p *InMemoryRecordStorePrinter) Start(ctx context.Context) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.cancel != nil {
		fmt.Println("Printer already running.")
		return
	}

	internalCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel

	go p.run(internalCtx)
	fmt.Println("Printer started.")
}

func (p *InMemoryRecordStorePrinter) run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			p.mu.Lock()
			p.cancel = nil
			p.mu.Unlock()
			fmt.Println("Printer run-loop stopping.")
			return

		case <-ticker.C:
			records := p.store.Read()
			if len(records) == 0 {
				continue
			}

			fmt.Printf("\n--- Printing %d Records ---\n", len(records))
			for _, record := range records {
				if content, err := json.MarshalIndent(record, "", "  "); err == nil {
					fmt.Printf("%s\n", string(content))
				} else {
					fmt.Printf("Error marshaling record: %v\n", err)
				}
			}
			fmt.Println("--- End of Print ---")
		}
	}
}

func (p *InMemoryRecordStorePrinter) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.cancel != nil {
		fmt.Println("Requesting printer stop...")
		p.cancel()
	} else {
		fmt.Println("Printer was already stopped.")
	}
}

type Transport struct {
	base  http.RoundTripper
	store RecordStore
}

func (r *Transport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := r.base.RoundTrip(request)

	record := &Record{
		Url: request.URL.String(),
		Request: &RequestRecord{
			Method:        request.Method,
			Headers:       request.Header,
			ContentLength: request.ContentLength,
		},
		CreatedAt: time.Now(),
	}

	if err != nil {
		record.Err = err.Error()
	} else {
		record.Response = &ResponseRecord{
			StatusCode:    response.StatusCode,
			Headers:       response.Header,
			ContentLength: response.ContentLength,
		}
	}

	r.store.Save(record)

	return response, err
}

func NewTransport(store RecordStore) *Transport {
	return &Transport{
		base:  http.DefaultTransport,
		store: store,
	}
}

func main() {
	fmt.Println("Application starting... Press Ctrl+C to exit.")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	store := &InMemoryRecordStore{}

	printer := &InMemoryRecordStorePrinter{
		store:    store,
		interval: 5 * time.Second,
	}
	printer.Start(ctx)

	client := http.Client{
		Transport: NewTransport(store),
		Timeout:   10 * time.Second,
	}

	go func() {
		resp, err := client.Get("https://httpbin.org/get")
		if err == nil {
			resp.Body.Close()
		}

		time.Sleep(1 * time.Second)

		resp, err = client.Get("https://httpbin.org/status/404")
		if err == nil {
			resp.Body.Close()
		}

		time.Sleep(1 * time.Second)

		client.Get("http://domain-does-not-exist.invalid")
	}()

	<-ctx.Done()

	fmt.Println("\nInterrupt signal received. Shutting down...")
	printer.Stop()

	time.Sleep(500 * time.Millisecond)
	fmt.Println("Shutdown complete.")
}
