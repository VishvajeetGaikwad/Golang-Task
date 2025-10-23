package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// This program implements:
// 1) HTTP server with POST /ingest that accepts the input JSON (as described in the PDF)
// 2) Pushes the raw input into a channel
// 3) A pool of workers (goroutines) read from the channel, transform the payload to the output format
//    and POST it to the webhook URL (configurable via WEBHOOK_URL env var)
// 4) Each incoming request is acknowledged quickly (202) while processing happens asynchronously in workers

// Output structures
type ValueType struct {
	Value string `json:"value"`
	Type  string `json:"type"`
}

type OutputPayload struct {
	Event          string                `json:"event"`
	EventType      string                `json:"event_type"`
	AppID          string                `json:"app_id"`
	UserID         string                `json:"user_id"`
	MessageID      string                `json:"message_id"`
	PageTitle      string                `json:"page_title"`
	PageURL        string                `json:"page_url"`
	BrowserLanguage string               `json:"browser_language"`
	ScreenSize     string                `json:"screen_size"`
	Attributes     map[string]ValueType `json:"attributes"`
	Traits         map[string]ValueType `json:"traits"`
}

// RawMessage type to keep dynamic keys
type RawMessage map[string]interface{}

var (
	workerCount int = 4
	jobCh       chan RawMessage
	webhookURL  string
)

func main() {
	// Read WEBHOOK_URL and optionally WORKERS from env
	webhookURL = os.Getenv("WEBHOOK_URL")
	if webhookURL == "" {
		log.Println("WEBHOOK_URL not set, defaulting to https://webhook.site/69e5538d-14f8-4531-881f-6b71dad5b3b8")
		webhookURL = "https://webhook.site/69e5538d-14f8-4531-881f-6b71dad5b3b8"
	}

	if wc := os.Getenv("WORKER_COUNT"); wc != "" {
		if n, err := strconv.Atoi(wc); err == nil && n > 0 {
			workerCount = n
		}
	}

	jobCh = make(chan RawMessage, 100)

	// Start worker pool
	for i := 0; i < workerCount; i++ {
		go worker(i, jobCh)
	}

	http.HandleFunc("/ingest", ingestHandler)
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	addr := ":" + port
	log.Printf("listening on %s (workers=%d)\n", addr, workerCount)
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}

func ingestHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		log.Printf("read body error: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	var raw RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		log.Printf("invalid json: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte("invalid json"))
		return
	}

	// Enqueue job - non-blocking if channel is full will block, you may change policy
	select {
	case jobCh <- raw:
		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte("accepted"))
	default:
		// channel full, return 503
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte("server busy"))
	}
}

func worker(id int, ch <-chan RawMessage) {
	log.Printf("worker %d started", id)
	for raw := range ch {
		// Each message processed in this goroutine
		if err := processMessage(raw); err != nil {
			log.Printf("worker %d: process error: %v", id, err)
		}
	}
}

func processMessage(raw RawMessage) error {
	out := OutputPayload{
		Attributes: make(map[string]ValueType),
		Traits:     make(map[string]ValueType),
	}

	// Simple known-field mapping
	if v, ok := getString(raw, "ev"); ok {
		out.Event = v
	}
	if v, ok := getString(raw, "et"); ok {
		out.EventType = v
	}
	if v, ok := getString(raw, "id"); ok {
		out.AppID = v
	}
	if v, ok := getString(raw, "uid"); ok {
		out.UserID = v
	}
	if v, ok := getString(raw, "mid"); ok {
		out.MessageID = v
	}
	if v, ok := getString(raw, "t"); ok {
		out.PageTitle = v
	}
	if v, ok := getString(raw, "p"); ok {
		out.PageURL = v
	}
	if v, ok := getString(raw, "l"); ok {
		out.BrowserLanguage = v
	}
	if v, ok := getString(raw, "sc"); ok {
		out.ScreenSize = v
	}

	// Parse attributes: atrkN, atrvN, atrtN
	attrMap := extractIndexedFields(raw, `^atrk(\d+)$`, `^atrv(\d+)$`, `^atrt(\d+)$`)
	for _, idx := range sortedKeys(attrMap) {
		k := attrMap[idx].Key
		v := attrMap[idx].Value
		tp := attrMap[idx].Type
		if k != "" {
			out.Attributes[k] = ValueType{Value: v, Type: tp}
		}
	}

	// Parse traits: uatrkN, uatrvN, uatrtN
	traitMap := extractIndexedFields(raw, `^uatrk(\d+)$`, `^uatrv(\d+)$`, `^uatrt(\d+)$`)
	for _, idx := range sortedKeys(traitMap) {
		k := traitMap[idx].Key
		v := traitMap[idx].Value
		tp := traitMap[idx].Type
		if k != "" {
			out.Traits[k] = ValueType{Value: v, Type: tp}
		}
	}

	payloadBytes, err := json.Marshal(out)
	if err != nil {
		return err
	}

	// POST to webhook URL with timeout
	client := &http.Client{Timeout: 10 * time.Second}
	req, err := http.NewRequest(http.MethodPost, webhookURL, strings.NewReader(string(payloadBytes)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		// success
		return nil
	}
	body, _ := io.ReadAll(resp.Body)
	return fmt.Errorf("webhook returned status %d: %s", resp.StatusCode, string(body))
}

func getString(m RawMessage, key string) (string, bool) {
	if v, ok := m[key]; ok {
		switch t := v.(type) {
		case string:
			return t, true
		case float64:
			// numbers in JSON unmarshal become float64
			return strconv.FormatFloat(t, 'f', -1, 64), true
		default:
			b, err := json.Marshal(t)
			if err == nil {
				return string(b), true
			}
		}
	}
	return "", false
}

// helper to collect indexed fields like key/value/type triplets
type kvt struct{
	Key string
	Value string
	Type string
}

func extractIndexedFields(raw RawMessage, keyRe string, valRe string, typeRe string) map[int]kvt {
	// find matches and group by index
	keyRegex := regexp.MustCompile(keyRe)
	valRegex := regexp.MustCompile(valRe)
	typeRegex := regexp.MustCompile(typeRe)

	m := make(map[int]kvt)

	for k, v := range raw {
		if km := keyRegex.FindStringSubmatch(k); km != nil {
			idx, _ := strconv.Atoi(km[1])
			cur := m[idx]
			cur.Key = fmt.Sprint(v)
			m[idx] = cur
		}
		if vm := valRegex.FindStringSubmatch(k); vm != nil {
			idx, _ := strconv.Atoi(vm[1])
			cur := m[idx]
			cur.Value = fmt.Sprint(v)
			m[idx] = cur
		}
		if tm := typeRegex.FindStringSubmatch(k); tm != nil {
			idx, _ := strconv.Atoi(tm[1])
			cur := m[idx]
			cur.Type = fmt.Sprint(v)
			m[idx] = cur
		}
	}
	return m
}

func sortedKeys(m map[int]kvt) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	return keys
}
