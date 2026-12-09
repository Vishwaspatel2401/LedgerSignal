// Command webhook-drill attacks the real ingestion service's webhook endpoint
// and measures what happens: forged and tampered signatures, oversized
// bodies, clients that never finish sending, a flood of forgeries while real
// webhooks arrive, and bursts of real webhooks.
//
//	go run ./cmd/webhook-drill -json after.json -before before.json
//
// It builds and runs the real service binary, in its own database
// (ledgersignal_webhook_drill, recreated each run) and Kafka topic, pointed
// at a fake Plaid started here (PLAID_API_URL). The fake Plaid publishes a
// verification key the drill holds, so the drill can sign genuine webhooks
// exactly as Plaid does; its /transactions/sync answers slowly with no
// changes, and counts every call. The service is restarted before each
// scenario, so one scenario's rate-limit tokens or memory don't leak into
// the next.
//
// What Plaid does with our answers (https://plaid.com/docs/api/webhooks/):
// it waits 10 seconds; it retries a timeout, a 5xx, a 408, 425 or 429 for
// up to 24 hours, first after 30 seconds; any other 4xx is never retried.
package main

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	"ledgersignal/ingestion/internal/crypto"
	"ledgersignal/ingestion/internal/storage"
)

const (
	servicePort = "8091"
	plaidPort   = "8092"
	drillDB     = "ledgersignal_webhook_drill"
	drillTopic  = "ledgersignal.drill.webhook"
	keyID       = "drill-key"
	items       = 100 // item-000 .. item-099, each with an encrypted token
	syncDelay   = 2 * time.Second
)

var serviceURL = "http://127.0.0.1:" + servicePort + "/webhooks/plaid"

func main() {
	jsonOut := flag.String("json", "", "write the measurements here as JSON")
	before := flag.String("before", "", "JSON from earlier runs (comma-separated), shown next to this one")
	only := flag.String("only", "", "run just these scenarios (comma-separated names)")
	flag.Parse()
	log.SetFlags(log.Ltime)

	if err := godotenv.Load(); err != nil {
		log.Fatal("run from ingestion/, where .env is: ", err)
	}
	ctx := context.Background()

	bin := buildService()
	dbURL := recreateDatabase(ctx)
	plaid := startFakePlaid()

	d := &drill{ctx: ctx, bin: bin, dbURL: dbURL, plaid: plaid}
	var results []result
	for _, sc := range scenarios {
		if *only != "" && !strings.Contains(","+*only+",", ","+sc.name+",") {
			continue
		}
		log.Printf("== %s", sc.name)
		d.restart(proxied[sc.name])
		r := result{Name: sc.name, Title: sc.title}
		r.Measures = sc.run(d)
		results = append(results, r)
		for _, m := range r.Measures {
			log.Printf("   %s: %s", m.Name, m.Value)
		}
	}
	d.stop()

	if *jsonOut != "" {
		b, _ := json.MarshalIndent(results, "", "  ")
		if err := os.WriteFile(*jsonOut, b, 0o644); err != nil {
			log.Fatal(err)
		}
	}
	var prev []result
	for _, path := range strings.Split(*before, ",") {
		if path == "" {
			continue
		}
		b, err := os.ReadFile(path)
		if err != nil {
			log.Fatal(err)
		}
		var some []result
		if err := json.Unmarshal(b, &some); err != nil {
			log.Fatal(err)
		}
		prev = append(prev, some...)
	}
	fmt.Print(markdown(results, prev))
}

// ---------------------------------------------------------------------------
// Results

type measure struct{ Name, Value string }

type result struct {
	Name, Title string
	Measures    []measure
}

func markdown(now, before []result) string {
	old := map[string]string{}
	for _, r := range before {
		for _, m := range r.Measures {
			old[r.Name+"/"+m.Name] = m.Value
		}
	}
	var b strings.Builder
	for _, r := range now {
		fmt.Fprintf(&b, "\n### %s\n\n", r.Title)
		if before != nil {
			b.WriteString("| Measure | Before | After |\n|---|---|---|\n")
		} else {
			b.WriteString("| Measure | Result |\n|---|---|\n")
		}
		for _, m := range r.Measures {
			if before != nil {
				fmt.Fprintf(&b, "| %s | %s | %s |\n", m.Name, orDash(old[r.Name+"/"+m.Name]), m.Value)
			} else {
				fmt.Fprintf(&b, "| %s | %s |\n", m.Name, m.Value)
			}
		}
	}
	return b.String()
}

func orDash(s string) string {
	if s == "" {
		return "–"
	}
	return s
}

// ---------------------------------------------------------------------------
// Fake Plaid

type fakePlaid struct {
	key *ecdsa.PrivateKey

	mu          sync.Mutex
	keyDown     bool // the key endpoint answers 500, as in a Plaid outage
	addTxn      bool // each sync returns one new transaction
	knownFetch  int
	otherFetch  int
	syncCalls   map[string]int
	inFlight    int
	maxInFlight int
	lastSyncEnd time.Time
	cursorSeq   int
}

func (f *fakePlaid) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.knownFetch, f.otherFetch, f.maxInFlight = 0, 0, 0
	f.keyDown = false
	f.addTxn = false
	f.syncCalls = map[string]int{}
	f.lastSyncEnd = time.Time{}
}

func (f *fakePlaid) totalSyncs() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.syncCalls {
		n += c
	}
	return n
}

func (f *fakePlaid) idle() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inFlight == 0
}

func startFakePlaid() *fakePlaid {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		log.Fatal(err)
	}
	f := &fakePlaid{key: key, syncCalls: map[string]int{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/webhook_verification_key/get", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			KeyID string `json:"key_id"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		known := req.KeyID == keyID
		if known {
			f.knownFetch++
		} else {
			f.otherFetch++
		}
		down := f.keyDown
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if down {
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(map[string]any{
				"error_type": "API_ERROR", "error_code": "INTERNAL_SERVER_ERROR",
				"error_message": "drill outage", "display_message": nil, "request_id": "drill",
			})
			return
		}
		if !known {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(map[string]any{
				"error_type": "INVALID_INPUT", "error_code": "INVALID_WEBHOOK_VERIFICATION_KEY_ID",
				"error_message": "invalid key_id", "display_message": nil, "request_id": "drill",
			})
			return
		}
		enc := base64.RawURLEncoding
		json.NewEncoder(w).Encode(map[string]any{
			"key": map[string]any{
				"alg": "ES256", "crv": "P-256", "kid": keyID, "kty": "EC", "use": "sig",
				"x":          enc.EncodeToString(f.key.X.FillBytes(make([]byte, 32))),
				"y":          enc.EncodeToString(f.key.Y.FillBytes(make([]byte, 32))),
				"created_at": 1700000000, "expired_at": nil,
			},
			"request_id": "drill",
		})
	})
	mux.HandleFunc("/transactions/sync", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			AccessToken string `json:"access_token"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		item := strings.TrimPrefix(req.AccessToken, "access-drill-")
		f.mu.Lock()
		f.syncCalls[item]++
		f.inFlight++
		if f.inFlight > f.maxInFlight {
			f.maxInFlight = f.inFlight
		}
		f.cursorSeq++
		cursor := "c" + strconv.Itoa(f.cursorSeq)
		added := []any{}
		if f.addTxn {
			// One new transaction per sync, so the sync writes an outbox
			// event and the drill can check the relay publishes it.
			added = append(added, map[string]any{
				"account_id": "acct-" + item, "transaction_id": "txn-" + cursor,
				"amount": 12.5, "iso_currency_code": "USD", "date": "2026-11-01",
				"name": "Drill " + cursor, "pending": false,
			})
		}
		f.mu.Unlock()

		time.Sleep(syncDelay) // a slow Plaid, so syncs overlap and the queue fills

		f.mu.Lock()
		f.inFlight--
		f.lastSyncEnd = time.Now()
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"added": added, "modified": []any{}, "removed": []any{},
			"next_cursor": cursor, "has_more": false, "request_id": "drill",
		})
	})
	ln, err := net.Listen("tcp", "127.0.0.1:"+plaidPort)
	if err != nil {
		log.Fatal("fake Plaid: ", err)
	}
	go http.Serve(ln, mux)
	return f
}

// ---------------------------------------------------------------------------
// Signing

func webhookBody(item string) []byte {
	return []byte(fmt.Sprintf(`{"webhook_type":"TRANSACTIONS","webhook_code":"SYNC_UPDATES_AVAILABLE","item_id":"%s","initial_update_complete":true,"historical_update_complete":true,"environment":"sandbox"}`, item))
}

func bodyHash(body []byte) string {
	h := sha256.Sum256(body)
	return hex.EncodeToString(h[:])
}

// sign makes a Plaid-Verification header the way Plaid does: an ES256 JWT,
// key ID in the header, issued-at and the body's SHA-256 in the claims.
func sign(key *ecdsa.PrivateKey, kid string, body []byte, iat time.Time) string {
	t := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iat": iat.Unix(), "request_body_sha256": bodyHash(body),
	})
	t.Header["kid"] = kid
	s, err := t.SignedString(key)
	if err != nil {
		log.Fatal(err)
	}
	return s
}

func (d *drill) genuine(item string) (string, []byte) {
	body := webhookBody(item)
	return sign(d.plaid.key, keyID, body, time.Now()), body
}

var otherKey, _ = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)

// forged is the cheapest believable forgery: the right key ID, signed with
// the wrong key.
func forged(item string) (string, []byte) {
	body := webhookBody(item)
	return sign(otherKey, keyID, body, time.Now()), body
}

// ---------------------------------------------------------------------------
// Service lifecycle

type drill struct {
	ctx      context.Context
	bin      string
	dbURL    string
	plaid    *fakePlaid
	db       *pgxpool.Pool // the drill's own connection: always direct, never through the proxy
	cmd      *exec.Cmd
	viaProxy bool
}

func buildService() string {
	bin := filepath.Join(os.TempDir(), "ledgersignal-webhook-drill-service")
	cmd := exec.Command("go", "build", "-o", bin, ".")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		log.Fatal("build service: ", err)
	}
	return bin
}

func recreateDatabase(ctx context.Context) string {
	base := os.Getenv("DATABASE_URL")
	admin, err := pgxpool.New(ctx, base)
	if err != nil {
		log.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+drillDB+" WITH (FORCE)"); err != nil {
		log.Fatal("drop drill database: ", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+drillDB); err != nil {
		log.Fatal("create drill database: ", err)
	}
	u, err := url.Parse(base)
	if err != nil {
		log.Fatal(err)
	}
	u.Path = "/" + drillDB
	return u.String()
}

// restart starts a fresh service on clean state: no audit rows, no cursors,
// no queued sync requests left over from the previous scenario.
func (d *drill) restart(viaProxy bool) {
	d.stop()
	d.plaid.reset()
	d.viaProxy = viaProxy
	if viaProxy {
		resetProxy()
	}
	if d.db != nil {
		d.resetState()
	}
	d.start()
	if d.db == nil {
		var err error
		d.db, err = pgxpool.New(d.ctx, d.dbURL)
		if err != nil {
			log.Fatal(err)
		}
		d.seed()
		d.resetState()
	}
}

func (d *drill) resetState() {
	// sync_requests only exists once the durable queue does (decision 64).
	_, err := d.db.Exec(d.ctx, `TRUNCATE audit_log, outbox; UPDATE items SET sync_cursor = NULL;
		DO $$ BEGIN IF to_regclass('sync_requests') IS NOT NULL THEN TRUNCATE sync_requests; END IF; END $$`)
	if err != nil {
		log.Fatal(err)
	}
}

// start runs the service binary and waits until it accepts connections.
func (d *drill) start() {
	logPath := filepath.Join(os.TempDir(), "ledgersignal-webhook-drill-service.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	dbURL := d.dbURL
	if d.viaProxy {
		dbURL = proxiedURL(d.dbURL)
	}
	cmd := exec.Command(d.bin)
	cmd.Env = append(os.Environ(),
		"DATABASE_URL="+dbURL,
		"PORT="+servicePort,
		"PLAID_API_URL=http://127.0.0.1:"+plaidPort,
		"KAFKA_TOPIC="+drillTopic,
	)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		log.Fatal("start service: ", err)
	}
	d.cmd = cmd
	deadline := time.Now().Add(30 * time.Second)
	for {
		c, err := net.Dial("tcp", "127.0.0.1:"+servicePort)
		if err == nil {
			c.Close()
			return
		}
		if time.Now().After(deadline) {
			log.Fatalf("service didn't start; see %s", logPath)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// crash kills the service the way a power cut or an OOM kill would: no
// shutdown code runs.
func (d *drill) crash() {
	d.cmd.Process.Kill()
	d.cmd.Wait()
	d.cmd = nil
}

// synced counts the given items whose sync committed (their cursor is set).
func (d *drill) synced(ids []string) int {
	var n int
	if err := d.db.QueryRow(d.ctx, "SELECT count(*) FROM items WHERE item_id = ANY($1) AND sync_cursor IS NOT NULL", ids).Scan(&n); err != nil {
		log.Fatal(err)
	}
	return n
}

func (d *drill) seed() {
	for i := 0; i < items; i++ {
		id := itemID(i)
		token, err := crypto.Encrypt([]byte("access-drill-" + id))
		if err != nil {
			log.Fatal(err)
		}
		if err := storage.SaveItem(d.ctx, d.db, id, token); err != nil {
			log.Fatal(err)
		}
	}
}

func itemID(i int) string { return fmt.Sprintf("item-%03d", i) }

func (d *drill) stop() {
	if d.cmd == nil {
		return
	}
	d.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan struct{})
	go func() { d.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		d.cmd.Process.Kill()
		<-done
	}
	d.cmd = nil
}

// rssMB is the service's resident memory, from ps.
func (d *drill) rssMB() float64 {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(d.cmd.Process.Pid)).Output()
	if err != nil {
		return 0
	}
	kb, _ := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	return kb / 1024
}

// watchPeakRSS samples memory until stop is closed, then returns the peak.
func (d *drill) watchPeakRSS(stop <-chan struct{}) <-chan float64 {
	out := make(chan float64, 1)
	go func() {
		peak := d.rssMB()
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stop:
				out <- peak
				return
			case <-t.C:
				if m := d.rssMB(); m > peak {
					peak = m
				}
			}
		}
	}()
	return out
}

func (d *drill) audit() map[string]int {
	rows, err := d.db.Query(d.ctx, "SELECT event_type, count(*) FROM audit_log GROUP BY 1")
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var k string
		var n int
		rows.Scan(&k, &n)
		out[k] = n
	}
	return out
}

// waitForSyncs waits until fake Plaid has seen no sync for a while and none
// is running, then returns how long after start the last one finished.
func (d *drill) waitForSyncs(start time.Time, quiet time.Duration) time.Duration {
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		n := d.plaid.totalSyncs()
		time.Sleep(quiet)
		if d.plaid.idle() && d.plaid.totalSyncs() == n {
			break
		}
	}
	d.plaid.mu.Lock()
	defer d.plaid.mu.Unlock()
	if d.plaid.lastSyncEnd.IsZero() {
		return 0
	}
	return d.plaid.lastSyncEnd.Sub(start)
}

// ---------------------------------------------------------------------------
// Sending

var client = &http.Client{
	Timeout:   60 * time.Second,
	Transport: &http.Transport{MaxIdleConnsPerHost: 200, MaxConnsPerHost: 0},
}

type reply struct {
	status int // 0 when the request failed outright
	err    error
	took   time.Duration
}

func post(header string, body io.Reader, size int64) reply {
	return postWith(client, header, body, size)
}

func postWith(c *http.Client, header string, body io.Reader, size int64) reply {
	req, _ := http.NewRequest(http.MethodPost, serviceURL, body)
	req.ContentLength = size
	req.Header.Set("Content-Type", "application/json")
	if header != "" {
		req.Header.Set("Plaid-Verification", header)
	}
	start := time.Now()
	resp, err := c.Do(req)
	took := time.Since(start)
	if err != nil {
		return reply{err: err, took: took}
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return reply{status: resp.StatusCode, took: took}
}

func postBytes(header string, body []byte) reply {
	return post(header, strings.NewReader(string(body)), int64(len(body)))
}

func statuses(rs []reply) string {
	count := map[string]int{}
	for _, r := range rs {
		k := strconv.Itoa(r.status)
		if r.status == 0 {
			k = "no reply (" + shortErr(r.err) + ")"
		}
		count[k]++
	}
	keys := make([]string, 0, len(count))
	for k := range count {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%d × %s", count[k], k))
	}
	return strings.Join(parts, ", ")
}

// shortErr keeps the last part of a network error: "connection reset by
// peer", "broken pipe", "timeout".
func shortErr(err error) string {
	msg := err.Error()
	if i := strings.LastIndex(msg, ": "); i >= 0 {
		msg = msg[i+2:]
	}
	return msg
}

func percentile(rs []reply, p float64) time.Duration {
	if len(rs) == 0 {
		return 0
	}
	ds := make([]time.Duration, len(rs))
	for i, r := range rs {
		ds[i] = r.took
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	return ds[int(p*float64(len(ds)-1))]
}

func ms(d time.Duration) string { return fmt.Sprintf("%d ms", d.Milliseconds()) }

func secs(d time.Duration) string { return fmt.Sprintf("%.1f s", d.Seconds()) }

// ---------------------------------------------------------------------------
// Scenarios

type scenario struct {
	name, title string
	run         func(*drill) []measure
}

// proxied lists scenarios where the service reaches Postgres through
// Toxiproxy (latency.go).
var proxied = map[string]bool{}

var scenarios = []scenario{
	{"signatures", "1. Forged, tampered and replayed signatures", signatures},
	{"big-bodies", "2. Five 100 MB bodies at once", bigBodies},
	{"slow-headers", "3. 200 clients that never finish their headers", slowHeaders},
	{"slow-body", "4. 10 clients that send their body a byte a second", slowBody},
	{"forged-flood", "5. Forgeries at 50 a second while Plaid sends 1 genuine webhook a second (20 s)", forgedFlood},
	{"unknown-keys", "6. Forgeries naming a new key ID each time, 50 a second (20 s)", unknownKeys},
	{"genuine-burst", "7. 60 genuine webhooks for 60 items at once (Plaid takes 2 s per sync)", genuineBurst},
	{"duplicate-burst", "8. 20 genuine webhooks for one item at once", duplicateBurst},
	{"key-outage", "9. Plaid's key endpoint is down when a genuine webhook arrives, then recovers", keyOutage},
	{"crash", "10. The service is killed with 30 syncs accepted, then restarted", crashWithQueuedSyncs},
}

// crashWithQueuedSyncs: Plaid gets 200 for 30 webhooks, so it will never send
// them again. Then the process dies (kill -9) while most of those syncs are
// still waiting, and comes back. How many items get synced without a new
// webhook?
func crashWithQueuedSyncs(d *drill) []measure {
	const n = 30
	var ids []string
	var rs []reply
	for i := 0; i < n; i++ {
		id := itemID(i)
		ids = append(ids, id)
		h, b := d.genuine(id)
		rs = append(rs, postBytes(h, b))
	}
	time.Sleep(500 * time.Millisecond) // 3 syncs are mid-call to Plaid
	d.crash()
	before := d.synced(ids)

	restarted := time.Now()
	d.start()
	var allAfter time.Duration
	at20s := -1
	deadline := restarted.Add(90 * time.Second)
	for time.Now().Before(deadline) {
		got := d.synced(ids)
		if at20s < 0 && time.Since(restarted) >= 20*time.Second {
			at20s = got
		}
		if got == n {
			allAfter = time.Since(restarted)
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if at20s < 0 {
		at20s = n // all done before 20 s
	}
	after := d.synced(ids)
	all := "never (gave up after 90 s)"
	if allAfter > 0 {
		all = secs(allAfter)
	}
	return []measure{
		{"Replies before the crash", statuses(rs)},
		{"Items synced when it died", fmt.Sprintf("%d of %d", before, n)},
		{"Synced within 20 s of the restart (27 waiting × 2 s ÷ 3 workers = 18 s)", fmt.Sprintf("%d of %d", at20s, n)},
		{"Items synced after the restart, with no new webhook", fmt.Sprintf("%d of %d", after, n)},
		{"All synced after", all},
	}
}

// keyOutage: the service has just started, so its key cache is empty, and
// Plaid's key endpoint fails. What we answer decides whether Plaid retries.
func keyOutage(d *drill) []measure {
	d.plaid.mu.Lock()
	d.plaid.keyDown = true
	d.plaid.mu.Unlock()
	h, b := d.genuine(itemID(70))
	during := postBytes(h, b)
	d.plaid.mu.Lock()
	d.plaid.keyDown = false
	d.plaid.mu.Unlock()
	// What Plaid does next depends on the status (it retries 5xx, 408, 425 and
	// 429; any other 4xx is final). Simulate its retry only if it would make one.
	retried := "no: Plaid treats this as final"
	synced := 0
	if retryable(during.status) {
		h, b = d.genuine(itemID(70))
		again := postBytes(h, b)
		d.waitForSyncs(time.Now(), 3*time.Second)
		synced = d.plaid.syncCalls[itemID(70)]
		retried = fmt.Sprintf("yes: the retry got %d", again.status)
	}
	return []measure{
		{"Reply while the key endpoint is down", strconv.Itoa(during.status)},
		{"Does Plaid retry?", retried},
		{"Item synced in the end", strconv.FormatBool(synced > 0)},
	}
}

func retryable(status int) bool {
	return status >= 500 || status == 408 || status == 425 || status == 429
}

func signatures(d *drill) []measure {
	key := d.plaid.key
	type tc struct {
		name   string
		header string
		body   []byte
	}
	gh, gb := d.genuine(itemID(0))
	b1 := webhookBody(itemID(1))
	b2 := webhookBody(itemID(2))
	b3 := webhookBody(itemID(3))
	b4 := webhookBody(itemID(4))
	b5 := webhookBody(itemID(5))
	b6 := webhookBody(itemID(6))
	b7 := webhookBody(itemID(7))

	none := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{"iat": time.Now().Unix(), "request_body_sha256": bodyHash(b5)})
	none.Header["kid"] = keyID
	noneHeader, _ := none.SignedString(jwt.UnsafeAllowNoneSignatureType)

	pubDER, _ := x509.MarshalPKIXPublicKey(&key.PublicKey)
	hs := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"iat": time.Now().Unix(), "request_body_sha256": bodyHash(b6)})
	hs.Header["kid"] = keyID
	hsHeader, _ := hs.SignedString(pubDER)

	cases := []tc{
		{name: "Genuine", header: gh, body: gb},
		{name: "The same genuine webhook again, a second later", header: gh, body: gb},
		{name: "No Plaid-Verification header", header: "", body: b1},
		{name: "Header isn't a JWT", header: "not-a-jwt", body: b1},
		{name: "Key ID Plaid never issued", header: sign(key, "made-up-key", b2, time.Now()), body: b2},
		{name: "Right key ID, signed with another key", header: sign(otherKey, keyID, b3, time.Now()), body: b3},
		{name: "Body changed after signing", header: sign(key, keyID, b4, time.Now()), body: webhookBody(itemID(40))},
		{name: "Signed 6 minutes ago", header: sign(key, keyID, b7, time.Now().Add(-6*time.Minute)), body: b7},
		{name: `alg "none"`, header: noneHeader, body: b5},
		{name: "HS256 with the public key as the secret", header: hsHeader, body: b6},
	}
	var out []measure
	for i, c := range cases {
		if i > 0 {
			time.Sleep(time.Second)
		}
		r := postBytes(c.header, c.body)
		out = append(out, measure{c.name, strconv.Itoa(r.status)})
	}
	d.waitForSyncs(time.Now(), 3*time.Second)
	a := d.audit()
	out = append(out,
		measure{"Plaid sync calls for the genuine webhook and its repeat", strconv.Itoa(d.plaid.totalSyncs())},
		measure{"Audit rows: rejected", strconv.Itoa(a["webhook_rejected"])},
		measure{"Audit rows: accepted", strconv.Itoa(a["webhook_accepted"])},
	)
	return out
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = '0'
	}
	return len(p), nil
}

func bigBodies(d *drill) []measure {
	const n, size = 5, 100 << 20
	before := d.rssMB()
	stop := make(chan struct{})
	peak := d.watchPeakRSS(stop)
	start := time.Now()
	rs := make([]reply, n)
	var wg sync.WaitGroup
	for i := range rs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rs[i] = post("not-a-jwt", io.LimitReader(zeros{}, size), size)
		}(i)
	}
	wg.Wait()
	took := time.Since(start)
	time.Sleep(200 * time.Millisecond)
	close(stop)
	p := <-peak

	h, b := d.genuine(itemID(9))
	after := postBytes(h, b)
	return []measure{
		{"Replies", statuses(rs)},
		{"Service memory before", fmt.Sprintf("%.0f MB", before)},
		{"Service memory at peak", fmt.Sprintf("%.0f MB", p)},
		{"Time until all 5 were answered", secs(took)},
		{"A genuine webhook straight after", strconv.Itoa(after.status)},
	}
}

// openRaw opens a TCP connection and reports when the server closes it.
func openRaw(prefix string) (net.Conn, <-chan time.Time, error) {
	c, err := net.Dial("tcp", "127.0.0.1:"+servicePort)
	if err != nil {
		return nil, nil, err
	}
	if _, err := c.Write([]byte(prefix)); err != nil {
		c.Close()
		return nil, nil, err
	}
	closed := make(chan time.Time, 1)
	go func() {
		r := bufio.NewReader(c)
		for {
			if _, err := r.ReadByte(); err != nil {
				closed <- time.Now()
				return
			}
		}
	}()
	return c, closed, nil
}

func slowHeaders(d *drill) []measure {
	const n, watch = 200, 30 * time.Second
	start := time.Now()
	var conns []net.Conn
	var closedAt []<-chan time.Time
	for i := 0; i < n; i++ {
		c, ch, err := openRaw("POST /webhooks/plaid HTTP/1.1\r\nHost: localhost\r\n")
		if err != nil {
			log.Fatal(err)
		}
		conns = append(conns, c)
		closedAt = append(closedAt, ch)
	}
	// Keep each one alive with a header byte every 2 seconds, never finishing.
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				for _, c := range conns {
					c.Write([]byte("X"))
				}
			}
		}
	}()
	time.Sleep(time.Second)
	h, b := d.genuine(itemID(10))
	during := postBytes(h, b)

	return append(countClosed(closedAt, start, watch, stop, conns),
		measure{"A genuine webhook during the attack", fmt.Sprintf("%d in %s", during.status, ms(during.took))})
}

func slowBody(d *drill) []measure {
	const n, watch = 10, 30 * time.Second
	start := time.Now()
	var conns []net.Conn
	var closedAt []<-chan time.Time
	for i := 0; i < n; i++ {
		c, ch, err := openRaw("POST /webhooks/plaid HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nPlaid-Verification: x\r\nContent-Length: 1000\r\n\r\n")
		if err != nil {
			log.Fatal(err)
		}
		conns = append(conns, c)
		closedAt = append(closedAt, ch)
	}
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				for _, c := range conns {
					c.Write([]byte("0"))
				}
			}
		}
	}()
	time.Sleep(200 * time.Millisecond)
	h, b := d.genuine(itemID(11))
	during := postBytes(h, b)
	return append(countClosed(closedAt, start, watch, stop, conns),
		measure{"A genuine webhook straight after they connected", fmt.Sprintf("%d in %s", during.status, ms(during.took))})
}

func countClosed(closedAt []<-chan time.Time, start time.Time, watch time.Duration, stop chan struct{}, conns []net.Conn) []measure {
	deadline := time.After(time.Until(start.Add(watch)))
	var times []time.Duration
	pending := append([]<-chan time.Time(nil), closedAt...)
loop:
	for len(pending) > 0 {
		select {
		case <-deadline:
			break loop
		default:
		}
		next := pending[:0]
		for _, ch := range pending {
			select {
			case t := <-ch:
				times = append(times, t.Sub(start))
			default:
				next = append(next, ch)
			}
		}
		pending = next
		time.Sleep(20 * time.Millisecond)
	}
	close(stop)
	for _, c := range conns {
		c.Close()
	}
	out := []measure{{fmt.Sprintf("Closed by the server within %s", secs(watch)), fmt.Sprintf("%d of %d", len(times), len(closedAt))}}
	if len(times) > 0 {
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		out = append(out, measure{"Closed after", fmt.Sprintf("%s – %s", secs(times[0]), secs(times[len(times)-1]))})
	} else {
		out = append(out, measure{"Closed after", "still open"})
	}
	return out
}

// flood sends gen(i) at rate per second for dur, and returns the replies.
func flood(rate int, dur time.Duration, gen func(i int) (string, []byte)) []reply {
	var mu sync.Mutex
	var rs []reply
	var wg sync.WaitGroup
	t := time.NewTicker(time.Second / time.Duration(rate))
	defer t.Stop()
	end := time.Now().Add(dur)
	for i := 0; time.Now().Before(end); i++ {
		<-t.C
		h, b := gen(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := postBytes(h, b)
			mu.Lock()
			rs = append(rs, r)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return rs
}

func forgedFlood(d *drill) []measure {
	const dur = 20 * time.Second
	var genuine []reply
	var gmu sync.Mutex
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < int(dur/time.Second); i++ {
			h, b := d.genuine(itemID(20 + i))
			r := postBytes(h, b)
			gmu.Lock()
			genuine = append(genuine, r)
			gmu.Unlock()
			time.Sleep(time.Second)
		}
	}()
	fs := flood(50, dur, func(i int) (string, []byte) { return forged(itemID(50 + i%50)) })
	<-done
	d.waitForSyncs(time.Now(), 3*time.Second)
	ok := 0
	for _, r := range genuine {
		if r.status == http.StatusOK {
			ok++
		}
	}
	a := d.audit()
	return []measure{
		{"Genuine webhooks accepted", fmt.Sprintf("%d of %d", ok, len(genuine))},
		{"Genuine replies", statuses(genuine)},
		{"Forged replies", statuses(fs)},
		{"Syncs started", strconv.Itoa(d.plaid.totalSyncs())},
		{"Audit rows written", strconv.Itoa(a["webhook_rejected"] + a["webhook_rate_limited"] + a["webhook_accepted"])},
	}
}

func unknownKeys(d *drill) []measure {
	var seq atomic.Int64
	rs := flood(50, 20*time.Second, func(i int) (string, []byte) {
		b := webhookBody(itemID(60))
		return sign(otherKey, fmt.Sprintf("made-up-%d", seq.Add(1)), b, time.Now()), b
	})
	d.plaid.mu.Lock()
	fetches := d.plaid.otherFetch
	d.plaid.mu.Unlock()
	return []measure{
		{"Replies", statuses(rs)},
		{"Calls we made to Plaid's key endpoint", strconv.Itoa(fetches)},
	}
}

func genuineBurst(d *drill) []measure {
	const n = 60
	start := time.Now()
	rs := make([]reply, n)
	var wg sync.WaitGroup
	for i := range rs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			h, b := d.genuine(itemID(i))
			rs[i] = postBytes(h, b)
		}(i)
	}
	wg.Wait()
	last := d.waitForSyncs(start, 3*time.Second)
	slow := 0
	for _, r := range rs {
		if r.took > 10*time.Second || r.status == 0 {
			slow++
		}
	}
	return []measure{
		{"Replies", statuses(rs)},
		{"Reply time, median / slowest", ms(percentile(rs, 0.5)) + " / " + ms(percentile(rs, 1))},
		{"Replies slower than Plaid's 10 s limit", strconv.Itoa(slow)},
		{"Items synced", strconv.Itoa(len(d.plaid.syncCalls))},
		{"Last sync finished after", secs(last)},
	}
}

func duplicateBurst(d *drill) []measure {
	const n = 20
	start := time.Now()
	rs := make([]reply, n)
	var wg sync.WaitGroup
	for i := range rs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			h, b := d.genuine(itemID(0))
			rs[i] = postBytes(h, b)
		}(i)
	}
	wg.Wait()
	last := d.waitForSyncs(start, 3*time.Second)
	return []measure{
		{"Replies", statuses(rs)},
		{"Reply time, median / slowest", ms(percentile(rs, 0.5)) + " / " + ms(percentile(rs, 1))},
		{"Plaid sync calls for that item", strconv.Itoa(d.plaid.syncCalls[itemID(0)])},
		{"Last sync finished after", secs(last)},
	}
}
