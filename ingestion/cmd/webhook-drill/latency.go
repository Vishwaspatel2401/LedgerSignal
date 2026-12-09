package main

// Postgres failure scenarios. The service reaches Postgres through Toxiproxy
// (docker compose up -d toxiproxy), which the drill tells to slow, stall,
// black-hole or refuse the connection; the drill's own checks go straight to
// Postgres. Webhooks are sent the way Plaid sends them: it gives up on a
// reply after 10 seconds, and retries anything it didn't get a 2xx for in
// time, first 30 seconds later (https://plaid.com/docs/api/webhooks/).

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const (
	toxiproxyAPI = "http://127.0.0.1:8474"
	proxyName    = "ledgersignal-postgres"
	proxyListen  = "0.0.0.0:25432"
	proxyHost    = "127.0.0.1:25432"
	proxyTarget  = "postgres:5432" // the compose service, as Toxiproxy sees it
	plaidTimeout = 10 * time.Second
)

func init() {
	for _, name := range []string{"pg-slow", "pg-stall", "pg-blackhole", "pg-quiet-blackhole", "pg-down"} {
		proxied[name] = true
	}
	scenarios = append(scenarios,
		scenario{name: "pg-slow", title: "11. Every Postgres reply 200 ms late", run: pgSlow},
		scenario{name: "pg-stall", title: "12. Postgres replies 25 s late for 30 s, then recovers", run: pgStall},
		scenario{name: "pg-blackhole", title: "13. Postgres traffic silently dropped for 20 s, then flows again", run: pgBlackhole},
		scenario{name: "pg-quiet-blackhole", title: "14. Postgres traffic silently dropped for 30 s while no webhooks arrive, then flows again", run: pgQuietBlackhole},
		scenario{name: "pg-down", title: "15. Postgres refuses connections for 15 s, then comes back", run: pgDown},
	)
}

// plaidClient gives up after 10 seconds, as Plaid does.
var plaidClient = &http.Client{
	Timeout:   plaidTimeout,
	Transport: &http.Transport{MaxIdleConnsPerHost: 200},
}

// ---------------------------------------------------------------------------
// Toxiproxy

func toxi(method, path string, body any) {
	var buf bytes.Buffer
	if body != nil {
		json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequest(method, toxiproxyAPI+path, &buf)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatalf("Toxiproxy isn't reachable (docker compose up -d toxiproxy): %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && !(method == http.MethodDelete && resp.StatusCode == http.StatusNotFound) {
		var msg bytes.Buffer
		msg.ReadFrom(resp.Body)
		log.Fatalf("Toxiproxy %s %s: %d %s", method, path, resp.StatusCode, msg.String())
	}
}

// resetProxy leaves exactly one clean, enabled proxy in front of Postgres.
func resetProxy() {
	toxi(http.MethodDelete, "/proxies/"+proxyName, nil)
	toxi(http.MethodPost, "/proxies", map[string]any{
		"name": proxyName, "listen": proxyListen, "upstream": proxyTarget, "enabled": true,
	})
}

func addToxic(name, kind string, attrs map[string]any) {
	toxi(http.MethodPost, "/proxies/"+proxyName+"/toxics", map[string]any{
		"name": name, "type": kind, "stream": "downstream", "toxicity": 1.0, "attributes": attrs,
	})
}

func removeToxic(name string) {
	toxi(http.MethodDelete, "/proxies/"+proxyName+"/toxics/"+name, nil)
}

func setProxyEnabled(on bool) {
	toxi(http.MethodPost, "/proxies/"+proxyName, map[string]any{"enabled": on})
}

func proxiedURL(direct string) string {
	u, err := url.Parse(direct)
	if err != nil {
		log.Fatal(err)
	}
	u.Host = proxyHost
	return u.String()
}

// ---------------------------------------------------------------------------
// Plaid-like sending

// delivery is one webhook as Plaid sees it.
type delivery struct {
	item  string
	reply reply
}

// delivered: Plaid got a 2xx within its 10 seconds and won't send it again.
func (d delivery) delivered() bool {
	return d.reply.status >= 200 && d.reply.status < 300 && d.reply.took <= plaidTimeout
}

// sendEvery sends a genuine webhook for each item, one every `every`, each
// on its own goroutine, and returns them all once every reply is in.
func (d *drill) sendEvery(items []string, every time.Duration) []delivery {
	out := make([]delivery, len(items))
	var wg sync.WaitGroup
	for i, item := range items {
		if i > 0 {
			time.Sleep(every)
		}
		wg.Add(1)
		go func(i int, item string) {
			defer wg.Done()
			h, b := d.genuine(item)
			out[i] = delivery{item, postWith(plaidClient, h, bytes.NewReader(b), int64(len(b)))}
		}(i, item)
	}
	wg.Wait()
	return out
}

// retryUndelivered does what Plaid does with anything it didn't get a 2xx
// for in time: sends it again (Plaid's first retry is 30 s later; the drill
// sends it as soon as it's called).
func (d *drill) retryUndelivered(ds []delivery) []delivery {
	var again []string
	for _, x := range ds {
		if !x.delivered() {
			again = append(again, x.item)
		}
	}
	return d.sendEvery(again, 0)
}

func replyStats(ds []delivery) (statuses_, times string, late int) {
	rs := make([]reply, len(ds))
	for i, x := range ds {
		rs[i] = x.reply
		if x.reply.took > plaidTimeout || x.reply.status == 0 {
			late++
		}
	}
	return statuses(rs), ms(percentile(rs, 0.5)) + " / " + ms(percentile(rs, 1)), late
}

func countDelivered(ds []delivery) int {
	n := 0
	for _, x := range ds {
		if x.delivered() {
			n++
		}
	}
	return n
}

// waitSynced waits up to `limit` for every item to have a committed sync,
// and returns how many did and how long the last one took.
func (d *drill) waitSynced(ids []string, from time.Time, limit time.Duration) (int, string) {
	deadline := from.Add(limit)
	for time.Now().Before(deadline) {
		if d.synced(ids) == len(ids) {
			return len(ids), secs(time.Since(from))
		}
		time.Sleep(200 * time.Millisecond)
	}
	return d.synced(ids), fmt.Sprintf("not all within %s", secs(limit))
}

// events reports outbox rows published to Kafka, of all queued.
func (d *drill) events() string {
	var total, published int
	if err := d.db.QueryRow(d.ctx, "SELECT count(*), count(published_at) FROM outbox").Scan(&total, &published); err != nil {
		log.Fatal(err)
	}
	return fmt.Sprintf("%d of %d", published, total)
}

// waitEvents waits up to limit for every queued outbox row to be published.
func (d *drill) waitEvents(limit time.Duration) string {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		var unpublished int
		d.db.QueryRow(d.ctx, "SELECT count(*) FROM outbox WHERE published_at IS NULL").Scan(&unpublished)
		if unpublished == 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	return d.events()
}

func (f *fakePlaid) setAddTxn() {
	f.mu.Lock()
	f.addTxn = true
	f.mu.Unlock()
}

func itemRange(from, n int) []string {
	var out []string
	for i := from; i < from+n; i++ {
		out = append(out, itemID(i))
	}
	return out
}

// ---------------------------------------------------------------------------
// Scenarios

func pgSlow(d *drill) []measure {
	d.plaid.setAddTxn()
	addToxic("slow", "latency", map[string]any{"latency": 200})
	ids := itemRange(0, 10)
	start := time.Now()
	ds := d.sendEvery(ids, time.Second)
	st, times, late := replyStats(ds)
	n, took := d.waitSynced(ids, start, 60*time.Second)
	return []measure{
		{"Replies", st},
		{"Reply time, median / slowest", times},
		{"Replies Plaid gave up on (over 10 s)", fmt.Sprint(late)},
		{"Items synced", fmt.Sprintf("%d of %d, last after %s", n, len(ids), took)},
		{"Events published", d.waitEvents(30 * time.Second)},
	}
}

// Slow enough that every query outlasts Plaid's patience, but every reply
// does arrive eventually: a database stuck behind a lock or a long vacuum.
func pgStall(d *drill) []measure {
	d.plaid.setAddTxn()
	ids := itemRange(20, 10)
	addToxic("stall", "latency", map[string]any{"latency": 25000})
	stallEnds := time.Now().Add(30 * time.Second)
	ds := d.sendEvery(ids, time.Second)
	time.Sleep(time.Until(stallEnds))
	removeToxic("stall")
	recovered := time.Now()

	st, times, late := replyStats(ds)
	retried := d.retryUndelivered(ds)
	n, took := d.waitSynced(ids, recovered, 90*time.Second)
	return []measure{
		{"Replies during the stall", st},
		{"Reply time, median / slowest", times},
		{"Replies Plaid gave up on (over 10 s)", fmt.Sprint(late)},
		{"Plaid's retries after recovery", fmt.Sprintf("%d, %d delivered", len(retried), countDelivered(retried))},
		{"Items synced after recovery", fmt.Sprintf("%d of %d, last after %s", n, len(ids), took)},
		{"Events published", d.waitEvents(30 * time.Second)},
	}
}

// Packets dropped with no error: a network partition, or a database host
// that froze. Nothing fails; queries just never get an answer.
func pgBlackhole(d *drill) []measure {
	d.plaid.setAddTxn()
	during := itemRange(40, 10)
	addToxic("blackhole", "timeout", map[string]any{"timeout": 0})
	holeEnds := time.Now().Add(20 * time.Second)
	ds := d.sendEvery(during, time.Second)
	time.Sleep(time.Until(holeEnds))
	removeToxic("blackhole")
	recovered := time.Now()

	st, times, late := replyStats(ds)
	retried := d.retryUndelivered(ds)
	after := itemRange(50, 5)
	fresh := d.sendEvery(after, 200*time.Millisecond)
	all := append(append([]string{}, during...), after...)
	n, took := d.waitSynced(all, recovered, 90*time.Second)
	fst, ftimes, _ := replyStats(fresh)
	return []measure{
		{"Replies while dropped", st},
		{"Reply time, median / slowest", times},
		{"Replies Plaid gave up on (over 10 s)", fmt.Sprint(late)},
		{"Plaid's retries after recovery", fmt.Sprintf("%d, %d delivered", len(retried), countDelivered(retried))},
		{"5 new webhooks after recovery", fmt.Sprintf("%s (median / slowest %s)", fst, ftimes)},
		{"Items synced within 90 s of recovery (10 during + 5 after)", fmt.Sprintf("%d of %d, %s", n, len(all), took)},
		{"Events published", d.waitEvents(30 * time.Second)},
	}
}

// The same partition, but with no webhook in flight: only the service's own
// background loops (the sync workers polling for work, the outbox relay) are
// talking to Postgres when it goes quiet. Do they notice it came back?
func pgQuietBlackhole(d *drill) []measure {
	d.plaid.setAddTxn()
	time.Sleep(2 * time.Second) // let the workers and relay settle into polling
	addToxic("blackhole", "timeout", map[string]any{"timeout": 0})
	time.Sleep(30 * time.Second)
	removeToxic("blackhole")
	recovered := time.Now()

	ids := itemRange(70, 5)
	ds := d.sendEvery(ids, 200*time.Millisecond)
	st, times, _ := replyStats(ds)
	n, took := d.waitSynced(ids, recovered, 60*time.Second)
	return []measure{
		{"5 webhooks after recovery", fmt.Sprintf("%s (median / slowest %s)", st, times)},
		{"Items synced within 60 s of recovery", fmt.Sprintf("%d of %d, %s", n, len(ids), took)},
		{"Events published", d.waitEvents(20 * time.Second)},
	}
}

func pgDown(d *drill) []measure {
	d.plaid.setAddTxn()
	ids := itemRange(60, 10)
	setProxyEnabled(false)
	downEnds := time.Now().Add(15 * time.Second)
	ds := d.sendEvery(ids, time.Second)
	time.Sleep(time.Until(downEnds))
	setProxyEnabled(true)
	recovered := time.Now()

	st, times, late := replyStats(ds)
	retried := d.retryUndelivered(ds)
	n, took := d.waitSynced(ids, recovered, 60*time.Second)
	return []measure{
		{"Replies while down", st},
		{"Reply time, median / slowest", times},
		{"Replies Plaid gave up on (over 10 s)", fmt.Sprint(late)},
		{"Plaid's retries after recovery", fmt.Sprintf("%d, %d delivered", len(retried), countDelivered(retried))},
		{"Items synced after recovery", fmt.Sprintf("%d of %d, last after %s", n, len(ids), took)},
		{"Events published", d.waitEvents(30 * time.Second)},
	}
}
