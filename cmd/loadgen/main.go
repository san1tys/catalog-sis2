// Команда loadgen — замкнутый (closed-loop) генератор нагрузки по REST для SIS #3.
//
// Профиль SIS #1: читатели — 70% GetProduct, 25% Search, 5% ListCategories;
// записи (Create/Update/Hide) идут отдельным потоком с фиксированным темпом.
// Последовательности запросов детерминированы (фиксированный -seed), поэтому
// повторы сравнимы. Один запуск = один повтор; -aggregate сводит повторы.
//
// Это локальный стенд: клиент, сервер и PostgreSQL делят одну машину.
// Фактический RPS — то, что стенд выдержал, а не целевая нагрузка.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type params struct {
	Repeat          int     `json:"repeat"`
	HTTPAddr        string  `json:"http_addr"`
	Concurrency     int     `json:"reader_concurrency"`
	Warmup          string  `json:"warmup"`
	Duration        string  `json:"measured_duration"`
	ClientTimeout   string  `json:"client_timeout"`
	WriteRatePerSec float64 `json:"write_rate_per_sec"`
	WriteMix        string  `json:"write_mix"`
	ReadMix         string  `json:"read_mix"`
	SearchMix       string  `json:"search_mix"`
	Seed            int64   `json:"rng_seed"`
	ReadRate        float64 `json:"read_rate_per_sec"`
	MaxInflight     int     `json:"max_inflight"`
	MaxID           int64   `json:"max_product_id"`
	HiddenPercent   int     `json:"hidden_percent_in_seed"`
	Mode            string  `json:"mode"`
	GoVersion       string  `json:"client_go"`
	OS              string  `json:"os"`
	Arch            string  `json:"arch"`
	GOMAXPROCS      int     `json:"gomaxprocs"`
	StartedUTC      string  `json:"started_utc"`
	FinishedUTC     string  `json:"finished_utc"`
	MeasuredSeconds float64 `json:"measured_seconds_actual"`
	// Начало окна измерения (UnixNano/1e6): offset_ns в raw.csv отсчитывается от него. Для привязки внешних событий
	// (отказы Kafka/Redis в bench/sis4/run-kafka-faults.sh). В старых прогонах поля нет.
	MeasureStartMs int64 `json:"measure_start_unix_ms,omitempty"`
	// Профиль популярных товаров (-hot-ids > 0); в прогонах без него поля отсутствуют.
	HotIDs     int    `json:"hot_ids,omitempty"`
	HotPercent int    `json:"hot_percent,omitempty"`
	HotSeed    int64  `json:"hot_seed,omitempty"`
	HotRange   string `json:"hot_id_range,omitempty"`
	HotSetHash string `json:"hot_set_sha256,omitempty"` // одинаков у прогонов с кэшем и без — набор тот же
	// Ступенчатая нагрузка (-stages) и переподключение (-close-idle-every); в прогонах без них полей нет.
	Stages         []stageParam `json:"stages,omitempty"`
	CloseIdleEvery string       `json:"close_idle_every,omitempty"`
}

type obs struct {
	at      time.Duration // от начала измеряемого окна
	op      string
	status  int // 0 = ошибка транспорта/таймаут
	errKind string
	latency time.Duration
	bytes   int
	xcache  string // заголовок X-Cache ответа (hit/miss/bypass); пусто — заголовка нет
	stage   int    // номер ступени (1…) в режиме -stages; 0 — без ступеней
}

var searchTemplates = []struct {
	name   string
	weight int
}{
	{"category_newest", 50}, // category=N&sort=newest&limit=24
	{"category_price", 30},  // category=N&sort=price_asc&limit=24
	{"brand_price_range", 10},
	{"text_q", 10}, // q=… (ILIKE)
}

var (
	sampMu  sync.Mutex
	samples = map[int][]string{}
)

// errSample хранит до 5 образцов тела ответа на каждый код ошибки (для разбора причин).
func errSample(code int, b []byte) {
	sampMu.Lock()
	defer sampMu.Unlock()
	if len(samples[code]) < 5 {
		if len(b) > 300 {
			b = b[:300]
		}
		samples[code] = append(samples[code], string(b))
	}
}

func fatal(err error) { fmt.Fprintln(os.Stderr, "loadgen:", err); os.Exit(1) }

func isHidden(id int64, hiddenPct int) bool { return (id*40499)%100 < int64(hiddenPct) }

func nextActive(id, maxID int64, hiddenPct int) int64 {
	for isHidden(id, hiddenPct) {
		id++
		if id > maxID {
			id = 1
		}
	}
	return id
}

// prevActive идёт вниз до ближайшего активного id (для Update: каждый id обновляется один раз).
func prevActive(id int64, hiddenPct int) int64 {
	for id > 1 && isHidden(id, hiddenPct) {
		id--
	}
	return id
}

func pickSearch(rng *rand.Rand) (name, path string) {
	n := rng.Intn(100)
	acc := 0
	chosen := searchTemplates[0].name
	for _, t := range searchTemplates {
		acc += t.weight
		if n < acc {
			chosen = t.name
			break
		}
	}
	// категории в seed смещены к малым id (2..20); берём равномерно — часть запросов попадает в редкие.
	cat := 2 + rng.Intn(19)
	switch chosen {
	case "category_newest":
		return chosen, fmt.Sprintf("/v1/search?category=%d&sort=newest&limit=24", cat)
	case "category_price":
		return chosen, fmt.Sprintf("/v1/search?category=%d&sort=price_asc&limit=24", cat)
	case "brand_price_range":
		lo := 10000 + rng.Intn(9000)*100
		return chosen, fmt.Sprintf("/v1/search?brand=%d&price_min_minor=%d&price_max_minor=%d&sort=price_asc&limit=24", 1+rng.Intn(10), lo, lo+200000)
	default:
		words := []string{"Phone", "Laptop", "Gadget", "Pro", "Lite", "Brand007"}
		return chosen, "/v1/search?q=" + words[rng.Intn(len(words))] + "&limit=24"
	}
}

func classify(err error, ctx context.Context) string {
	if ctx.Err() == context.DeadlineExceeded {
		return "client_timeout"
	}
	return "transport"
}

// hotSet выбирает n разных активных id из [maxID/4, 3*maxID/4] детерминированно по seed. Этот диапазон
// не задевают записи loadgen: update идёт вниз от maxID (не ниже maxID/2), hide — вверх от 1 (не выше
// maxID/2), а за прогон они проходят лишь сотни id; create добавляет id > maxID.
func hotSet(n int, seed, maxID int64, hiddenPct int) (ids []int64, idRange, hash string, err error) {
	lo, hi := maxID/4, 3*maxID/4
	if lo < 1 || int64(n) > (hi-lo+1)/2 {
		return nil, "", "", fmt.Errorf("-hot-ids %d слишком велик для диапазона [%d, %d]", n, lo, hi)
	}
	rng := rand.New(rand.NewSource(seed))
	seen := make(map[int64]bool, n)
	ids = make([]int64, 0, n)
	for len(ids) < n {
		id := lo + rng.Int63n(hi-lo+1)
		if isHidden(id, hiddenPct) || seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	h := sha256.New()
	for _, id := range ids {
		fmt.Fprintf(h, "%d\n", id)
	}
	return ids, fmt.Sprintf("[%d, %d]", lo, hi), hex.EncodeToString(h.Sum(nil)), nil
}

func do(hc *http.Client, timeout time.Duration, method, url string, hdr map[string]string, body []byte) (status int, n int, errKind string, d time.Duration) {
	status, n, errKind, d, _ = doX(hc, timeout, method, url, hdr, body)
	return
}

// doX — do с заголовком X-Cache ответа.
func doX(hc *http.Client, timeout time.Duration, method, url string, hdr map[string]string, body []byte) (status int, n int, errKind string, d time.Duration, xcache string) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return 0, 0, "request", 0, ""
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	start := time.Now()
	resp, err := hc.Do(req)
	if err != nil {
		return 0, 0, classify(err, ctx), time.Since(start), ""
	}
	xcache = resp.Header.Get("X-Cache")
	b, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	d = time.Since(start)
	if err != nil {
		return 0, 0, classify(err, ctx), d, xcache
	}
	if resp.StatusCode >= 400 {
		errSample(resp.StatusCode, b)
		return resp.StatusCode, len(b), "http_" + strconv.Itoa(resp.StatusCode), d, xcache
	}
	return resp.StatusCode, len(b), "", d, xcache
}

func main() {
	agg := flag.String("aggregate", "", "свести каталоги repeat-* из этой папки и выйти")
	addr := flag.String("http-addr", "127.0.0.1:8080", "REST адрес сервера")
	conc := flag.Int("concurrency", 16, "число читателей (замкнутый цикл)")
	warmup := flag.Duration("warmup", 15*time.Second, "прогрев (не входит в замеры)")
	duration := flag.Duration("duration", 120*time.Second, "длительность измеряемого окна")
	timeout := flag.Duration("timeout", 2500*time.Millisecond, "таймаут клиента на запрос")
	writeRate := flag.Float64("write-rate", 10, "записей в секунду отдельным потоком")
	readRate := flag.Float64("read-rate", 0, "запросов чтения в секунду (open-loop); 0 = замкнутый цикл по -concurrency")
	maxInflight := flag.Int("max-inflight", 2000, "лимит одновременных запросов в open-loop; сверх лимита запрос пишется как dropped_client_limit")
	seed := flag.Int64("seed", 1, "seed генератора запросов")
	maxID := flag.Int64("max-id", 1030927, "максимальный id в seed-базе")
	hiddenPct := flag.Int("hidden-percent", 3, "доля скрытых в seed, %")
	repeat := flag.Int("repeat", 1, "номер повтора")
	out := flag.String("out", "", "каталог результатов повтора")
	hotN := flag.Int("hot-ids", 0, "профиль популярных товаров: размер горячего набора id (0 — выключен, GET равномерно по всем активным id)")
	hotPct := flag.Int("hot-percent", 90, "доля GET карточек из горячего набора, % (при -hot-ids > 0)")
	hotSeed := flag.Int64("hot-seed", 42, "seed выбора горячего набора (отдельный от -seed)")
	stagesFlag := flag.String("stages", "", "ступенчатая нагрузка: список READ/WRITE@DUR через запятую, например 200/25@90s,400/50@90s; "+
		"чтения и записи open-loop, ступени идут подряд без пауз, прогрев -warmup — с темпом первой ступени; "+
		"окно измерения = сумма ступеней; несовместим с -read-rate, -write-rate, -duration")
	closeIdle := flag.Duration("close-idle-every", 0, "закрывать простаивающие keep-alive соединения с этим периодом (0 — нет); "+
		"нужно, чтобы новые pod за Service (HPA) получали часть соединений")
	flag.Parse()
	if *agg != "" {
		if err := aggregate(*agg); err != nil {
			fatal(err)
		}
		return
	}
	if *out == "" {
		fatal(fmt.Errorf("-out обязателен"))
	}
	var sch *schedule
	if *stagesFlag != "" {
		st, err := parseStages(*stagesFlag)
		if err != nil {
			fatal(err)
		}
		flag.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "read-rate", "write-rate", "duration", "concurrency":
				fatal(fmt.Errorf("-%s несовместим с -stages: темп и длительность задаются ступенями", f.Name))
			}
		})
		sch = newSchedule(*warmup, st)
		*duration = sch.total() - *warmup
	}
	if *closeIdle < 0 {
		fatal(fmt.Errorf("-close-idle-every должен быть >= 0"))
	}
	if *hotN < 0 || *hotPct < 0 || *hotPct > 100 {
		fatal(fmt.Errorf("-hot-ids должен быть >= 0, -hot-percent — от 0 до 100"))
	}
	var hot []int64
	var hotRange, hotHash string
	if *hotN > 0 {
		var err error
		if hot, hotRange, hotHash, err = hotSet(*hotN, *hotSeed, *maxID, *hiddenPct); err != nil {
			fatal(err)
		}
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		fatal(err)
	}
	base := "http://" + *addr
	idle := *conc + 4
	if (*readRate > 0 || sch != nil) && *maxInflight > idle {
		idle = *maxInflight
	}
	tr := &http.Transport{DisableCompression: true, MaxIdleConnsPerHost: idle, MaxIdleConns: idle}
	hc := &http.Client{Transport: tr}
	defer tr.CloseIdleConnections()

	started := time.Now()
	measureStart := started.Add(*warmup)
	end := measureStart.Add(*duration)
	var mu sync.Mutex
	var rows []obs
	var warmN int64
	record := func(o obs, t time.Time) {
		mu.Lock()
		defer mu.Unlock()
		if t.Before(measureStart) {
			warmN++
			return
		}
		o.at = t.Sub(measureStart)
		if sch != nil {
			o.stage = sch.index(t.Sub(started)) + 1
		}
		rows = append(rows, o)
	}

	var wg sync.WaitGroup
	pickRead := func(rng *rand.Rand) (op, path string) {
		switch n := rng.Intn(100); {
		case n < 70:
			// Без -hot-ids последовательность выборок та же, что раньше (лишних обращений к rng нет).
			if len(hot) > 0 && rng.Intn(100) < *hotPct {
				return "get", "/v1/products/" + strconv.FormatInt(hot[rng.Intn(len(hot))], 10)
			}
			return "get", "/v1/products/" + strconv.FormatInt(nextActive(1+rng.Int63n(*maxID), *maxID, *hiddenPct), 10)
		case n < 95:
			_, path = pickSearch(rng)
			return "search", path
		default:
			return "categories", "/v1/categories"
		}
	}
	if *readRate > 0 && sch == nil {
		// Open-loop: один диспетчер ставит запросы по расписанию, latency — от запланированного времени.
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(*seed*1000 + 998))
			interval := time.Duration(float64(time.Second) / *readRate)
			sem := make(chan struct{}, *maxInflight)
			next := started
			for next.Before(end) {
				if d := time.Until(next); d > 0 {
					time.Sleep(d)
				}
				sched := next
				next = next.Add(interval)
				op, path := pickRead(rng)
				select {
				case sem <- struct{}{}:
					wg.Add(1)
					go func() {
						defer wg.Done()
						defer func() { <-sem }()
						st, n, ek, d, xc := doX(hc, *timeout, "GET", base+path, nil, nil)
						if ek != "request" {
							d = time.Since(sched)
						}
						record(obs{op: op, status: st, errKind: ek, latency: d, bytes: n, xcache: xc}, sched)
					}()
				default:
					record(obs{op: op, errKind: "dropped_client_limit"}, sched)
				}
			}
		}()
	}
	for w := 0; w < *conc && *readRate <= 0 && sch == nil; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(*seed*1000 + int64(w)))
			for time.Now().Before(end) {
				op, path := pickRead(rng)
				t := time.Now()
				st, n, ek, d, xc := doX(hc, *timeout, "GET", base+path, nil, nil)
				record(obs{op: op, status: st, errKind: ek, latency: d, bytes: n, xcache: xc}, t)
			}
		}(w)
	}
	// Поток записей: фиксированный темп; Update/Hide идут по непересекающимся id (ожидаемая версия 1),
	// поэтому конфликтов версий нет, а читатели почти не натыкаются на скрытое.
	wg.Add(1)
	go func() {
		defer wg.Done()
		if *writeRate <= 0 || sch != nil {
			return
		}
		gen := newWriteGen(*seed, *maxID, *hiddenPct, *repeat)
		interval := time.Duration(float64(time.Second) / *writeRate)
		next := started
		for time.Now().Before(end) {
			if d := time.Until(next); d > 0 {
				time.Sleep(d)
			}
			next = next.Add(interval)
			t := time.Now()
			w := gen.next()
			st, n, ek, d := do(hc, *timeout, w.method, base+w.path, w.hdr, w.body)
			record(obs{op: w.op, status: st, errKind: ek, latency: d, bytes: n}, t)
		}
	}()
	if sch != nil {
		// Ступенчатая нагрузка (-stages): чтения и записи — open-loop по одному расписанию, без пауз между
		// ступенями; latency — от запланированного времени; общий лимит -max-inflight.
		sem := make(chan struct{}, *maxInflight)
		launch := func(rate func(stageSpec) float64, pick func() (op, method, path string, hdr map[string]string, body []byte, read bool)) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				off, ok := sch.first(rate)
				for ok {
					sched := started.Add(off)
					if d := time.Until(sched); d > 0 {
						time.Sleep(d)
					}
					op, method, path, hdr, body, read := pick()
					select {
					case sem <- struct{}{}:
						wg.Add(1)
						go func() {
							defer wg.Done()
							defer func() { <-sem }()
							var st, n int
							var ek, xc string
							var d time.Duration
							if read {
								st, n, ek, d, xc = doX(hc, *timeout, method, base+path, hdr, body)
							} else {
								st, n, ek, d = do(hc, *timeout, method, base+path, hdr, body)
							}
							if ek != "request" {
								d = time.Since(sched)
							}
							record(obs{op: op, status: st, errKind: ek, latency: d, bytes: n, xcache: xc}, sched)
						}()
					default:
						record(obs{op: op, errKind: "dropped_client_limit"}, sched)
					}
					off, ok = sch.after(off, rate)
				}
			}()
		}
		rrng := rand.New(rand.NewSource(*seed*1000 + 998))
		launch(func(s stageSpec) float64 { return s.Read }, func() (string, string, string, map[string]string, []byte, bool) {
			op, path := pickRead(rrng)
			return op, "GET", path, nil, nil, true
		})
		gen := newWriteGen(*seed, *maxID, *hiddenPct, *repeat)
		launch(func(s stageSpec) float64 { return s.Write }, func() (string, string, string, map[string]string, []byte, bool) {
			w := gen.next()
			return w.op, w.method, w.path, w.hdr, w.body, false
		})
	}
	if *closeIdle > 0 {
		// Периодически закрываются простаивающие keep-alive соединения: следующие запросы открывают новые, и
		// L4-балансировка Service (kube-proxy) распределяет их и на pod, появившиеся после старта (HPA).
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(*closeIdle)
			defer t.Stop()
			for now := range t.C {
				if !now.Before(end) {
					return
				}
				tr.CloseIdleConnections()
			}
		}()
	}
	wg.Wait()
	finished := time.Now()

	p := params{
		Repeat: *repeat, HTTPAddr: *addr, Concurrency: *conc, Warmup: warmup.String(), Duration: duration.String(),
		ClientTimeout: timeout.String(), WriteRatePerSec: *writeRate,
		WriteMix:  "70% create (Idempotency-Key уникален), 25% update (PATCH price_minor, If-Match 1), 5% hide (DELETE, If-Match 1); один поток, фиксированный темп",
		ReadMix:   "70% GET /v1/products/{id} (равномерно по активным id), 25% GET /v1/search, 5% GET /v1/categories; замкнутый цикл, один запрос на читателя в полёте",
		SearchMix: "50% category+sort=newest, 30% category+sort=price_asc, 10% brand+диапазон цены+price_asc, 10% q (ILIKE); limit=24",
		Seed:      *seed, MaxID: *maxID, HiddenPercent: *hiddenPct,
		Mode:      "closed-loop readers + fixed-rate writer; keep-alive клиент→сервер; сервер открывает новую сессию PostgreSQL на каждую операцию (S0, без пула)",
		GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, GOMAXPROCS: runtime.GOMAXPROCS(0),
		StartedUTC: started.UTC().Format(time.RFC3339), FinishedUTC: finished.UTC().Format(time.RFC3339),
		MeasuredSeconds: finished.Sub(measureStart).Seconds(), MeasureStartMs: measureStart.UnixMilli(),
	}
	if *readRate > 0 {
		p.ReadRate, p.MaxInflight = *readRate, *maxInflight
		p.ReadMix = "70% GET /v1/products/{id} (равномерно по активным id), 25% GET /v1/search, 5% GET /v1/categories; open-loop fixed-rate readers, latency от запланированного времени отправки, сверх -max-inflight запрос пишется как dropped_client_limit"
		p.Mode = fmt.Sprintf("open-loop fixed-rate readers (%.0f req/s, max-inflight %d) + fixed-rate writer; keep-alive клиент→сервер", *readRate, *maxInflight)
	}
	if sch != nil {
		p.ReadRate, p.WriteRatePerSec, p.Concurrency, p.MaxInflight = 0, 0, 0, *maxInflight
		p.Stages = sch.params()
		p.ReadMix = "70% GET /v1/products/{id} (равномерно по активным id), 25% GET /v1/search, 5% GET /v1/categories; open-loop по ступеням (stages), latency от запланированного времени отправки, сверх -max-inflight запрос пишется как dropped_client_limit"
		p.WriteMix = "70% create (Idempotency-Key уникален), 25% update (PATCH price_minor, If-Match 1), 5% hide (DELETE, If-Match 1); open-loop по ступеням (stages), latency от запланированного времени, тот же лимит -max-inflight"
		p.Mode = fmt.Sprintf("stepped open-loop: %d ступеней подряд (stages), чтения и записи по расписанию, max-inflight %d; keep-alive клиент→сервер", len(p.Stages), *maxInflight)
	}
	if *closeIdle > 0 {
		p.CloseIdleEvery = closeIdle.String()
	}
	if len(hot) > 0 {
		p.HotIDs, p.HotPercent, p.HotSeed, p.HotRange, p.HotSetHash = len(hot), *hotPct, *hotSeed, hotRange, hotHash
		p.ReadMix = strings.Replace(p.ReadMix, "(равномерно по активным id)",
			fmt.Sprintf("(%d%% — из горячего набора %d активных id %s, seed %d, равномерно внутри набора; остальные — равномерно по всем активным id)", *hotPct, len(hot), hotRange, *hotSeed), 1)
	}
	writeJSON(filepath.Join(*out, "params.json"), p)

	sort.Slice(rows, func(i, j int) bool { return rows[i].at < rows[j].at })
	var raw [][]string
	for _, r := range rows {
		row := []string{strconv.Itoa(*repeat), strconv.FormatInt(r.at.Nanoseconds(), 10), r.op, strconv.Itoa(r.status), r.errKind, strconv.FormatInt(r.latency.Nanoseconds(), 10), strconv.Itoa(r.bytes), r.xcache}
		if sch != nil {
			row = append(row, strconv.Itoa(r.stage))
		}
		raw = append(raw, row)
	}
	// Столбец x_cache добавлен в конец; -aggregate читает и старые файлы без него. Столбец stage — только в режиме -stages.
	rawHeader := []string{"repeat", "offset_ns", "operation", "http_status", "error_kind", "latency_ns", "response_bytes", "x_cache"}
	if sch != nil {
		rawHeader = append(rawHeader, "stage")
	}
	if err := writeCSV(filepath.Join(*out, "raw.csv"), rawHeader, raw); err != nil {
		fatal(err)
	}
	writeJSON(filepath.Join(*out, "error-samples.json"), samples)
	stats := summarize(rows, p.MeasuredSeconds)
	dropped := 0
	for _, r := range rows {
		if r.errKind == "dropped_client_limit" {
			dropped++
		}
	}
	summary := map[string]any{"warmup_requests_discarded": warmN, "measured_seconds": p.MeasuredSeconds, "dropped_client_limit": dropped, "operations": stats}
	var stageStats []stageSummary
	if sch != nil {
		stageStats = summarizeStages(sch, rows)
		summary["stages"] = stageStats
	}
	writeJSON(filepath.Join(*out, "summary.json"), summary)
	for _, s := range stats {
		fmt.Printf("repeat %d %-10s n=%-6d err=%-4d rps=%7.1f p50=%8.2f p95=%8.2f p99=%8.2f ms%s\n", *repeat, s.Operation, s.Requests, s.Errors, s.RPS, s.P50, s.P95, s.P99, s.cacheText())
	}
	for _, s := range stageStats {
		fmt.Println(s.text())
	}
}

type opStat struct {
	Operation string         `json:"operation"`
	Requests  int            `json:"requests"`
	Successes int            `json:"successes"`
	Errors    int            `json:"errors"`
	ErrKinds  map[string]int `json:"error_kinds,omitempty"`
	RPS       float64        `json:"rps"`
	P50       float64        `json:"p50_ms"`
	P95       float64        `json:"p95_ms"`
	P99       float64        `json:"p99_ms"`
	Max       float64        `json:"max_ms"`
	P95OK     float64        `json:"p95_success_only_ms"`
	P99OK     float64        `json:"p99_success_only_ms"`
	// X-Cache по ответам get в окне измерения; только для операции get и только если сервер отдавал
	// заголовок (в старых прогонах и других операциях полей нет).
	CacheHits    *int     `json:"cache_hits,omitempty"`
	CacheMisses  *int     `json:"cache_misses,omitempty"`
	CacheBypass  *int     `json:"cache_bypass,omitempty"`
	CacheHitRate *float64 `json:"cache_hit_rate,omitempty"` // hits / (hits + misses + bypass)
}

func (s opStat) hasCache() bool { return s.CacheHitRate != nil }

func (s opStat) cacheText() string {
	if !s.hasCache() {
		return ""
	}
	return fmt.Sprintf(" cache hit=%d miss=%d bypass=%d hit_rate=%.4f", *s.CacheHits, *s.CacheMisses, *s.CacheBypass, *s.CacheHitRate)
}

// cacheCSV — значения столбцов cache_* summary.csv (пусто, если заголовка не было).
func (s opStat) cacheCSV() []string {
	if !s.hasCache() {
		return []string{"", "", "", ""}
	}
	return []string{strconv.Itoa(*s.CacheHits), strconv.Itoa(*s.CacheMisses), strconv.Itoa(*s.CacheBypass), fmt.Sprintf("%.4f", *s.CacheHitRate)}
}

var opOrder = []string{"get", "search", "categories", "create", "update", "hide", "READS", "WRITES", "ALL"}

func quantile(v []float64, q float64) float64 {
	if len(v) == 0 {
		return 0
	}
	i := int(math.Ceil(q*float64(len(v)))) - 1
	if i < 0 {
		i = 0
	}
	return v[i]
}

func summarize(rows []obs, secs float64) []opStat {
	group := func(name string, match func(string) bool) opStat {
		s := opStat{Operation: name, ErrKinds: map[string]int{}}
		var all, ok []float64
		var hit, miss, byp int
		for _, r := range rows {
			if !match(r.op) {
				continue
			}
			switch r.xcache {
			case "hit":
				hit++
			case "miss":
				miss++
			case "bypass":
				byp++
			}
			ms := float64(r.latency) / float64(time.Millisecond)
			s.Requests++
			all = append(all, ms)
			if r.errKind != "" {
				s.Errors++
				s.ErrKinds[r.errKind]++
			} else {
				ok = append(ok, ms)
			}
		}
		sort.Float64s(all)
		sort.Float64s(ok)
		s.Successes = s.Requests - s.Errors
		s.RPS = float64(s.Requests) / secs
		s.P50, s.P95, s.P99 = quantile(all, .5), quantile(all, .95), quantile(all, .99)
		if len(all) > 0 {
			s.Max = all[len(all)-1]
		}
		s.P95OK, s.P99OK = quantile(ok, .95), quantile(ok, .99)
		if len(s.ErrKinds) == 0 {
			s.ErrKinds = nil
		}
		if name == "get" && hit+miss+byp > 0 {
			rate := float64(hit) / float64(hit+miss+byp)
			s.CacheHits, s.CacheMisses, s.CacheBypass, s.CacheHitRate = &hit, &miss, &byp, &rate
		}
		return s
	}
	isRead := func(o string) bool { return o == "get" || o == "search" || o == "categories" }
	var res []opStat
	for _, name := range opOrder {
		name := name
		var m func(string) bool
		switch name {
		case "READS":
			m = isRead
		case "WRITES":
			m = func(o string) bool { return !isRead(o) }
		case "ALL":
			m = func(string) bool { return true }
		default:
			m = func(o string) bool { return o == name }
		}
		s := group(name, m)
		if s.Requests > 0 {
			res = append(res, s)
		}
	}
	return res
}

func writeJSON(path string, v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		fatal(err)
	}
}

func writeCSV(path string, header []string, rows [][]string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if err := w.Write(header); err != nil {
		return err
	}
	for _, r := range rows {
		if err := w.Write(r); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

// aggregate читает repeat-*/raw.csv и пишет summary.csv (по повторам и объединённый) и summary.md.
func aggregate(dir string) error {
	files, _ := filepath.Glob(filepath.Join(dir, "repeat-*", "raw.csv"))
	sort.Strings(files)
	if len(files) == 0 {
		return fmt.Errorf("нет repeat-*/raw.csv в %s", dir)
	}
	var all []obs
	var header = []string{"repeat", "operation", "requests", "successes", "errors", "rps", "p50_ms", "p95_ms", "p99_ms", "max_ms", "p95_success_only_ms", "p99_success_only_ms", "error_kinds"}
	var csvRows [][]string
	var md strings.Builder
	md.WriteString("| Повтор | Операция | Запросов | Ошибок | RPS | p50 мс | p95 мс | p99 мс | max мс |\n|---|---|---:|---:|---:|---:|---:|---:|---:|\n")
	var totalSecs float64
	var cacheMD []string // строки таблицы X-Cache (только если сервер отдавал заголовок)
	emit := func(label string, stats []opStat) {
		for _, s := range stats {
			kinds, _ := json.Marshal(s.ErrKinds)
			row := []string{label, s.Operation, strconv.Itoa(s.Requests), strconv.Itoa(s.Successes), strconv.Itoa(s.Errors), fmt.Sprintf("%.2f", s.RPS), fmt.Sprintf("%.3f", s.P50), fmt.Sprintf("%.3f", s.P95), fmt.Sprintf("%.3f", s.P99), fmt.Sprintf("%.3f", s.Max), fmt.Sprintf("%.3f", s.P95OK), fmt.Sprintf("%.3f", s.P99OK), string(kinds)}
			csvRows = append(csvRows, append(row, s.cacheCSV()...))
			md.WriteString(fmt.Sprintf("| %s | %s | %d | %d | %.1f | %.2f | %.2f | %.2f | %.2f |\n", label, s.Operation, s.Requests, s.Errors, s.RPS, s.P50, s.P95, s.P99, s.Max))
			if s.hasCache() {
				cacheMD = append(cacheMD, fmt.Sprintf("| %s | %d | %d | %d | %.4f |", label, *s.CacheHits, *s.CacheMisses, *s.CacheBypass, *s.CacheHitRate))
			}
		}
	}
	for _, f := range files {
		fh, err := os.Open(f)
		if err != nil {
			return err
		}
		recs, err := csv.NewReader(fh).ReadAll()
		fh.Close()
		if err != nil {
			return err
		}
		var rows []obs
		label := strings.TrimPrefix(filepath.Base(filepath.Dir(f)), "repeat-")
		for _, r := range recs[1:] {
			at, _ := strconv.ParseInt(r[1], 10, 64)
			st, _ := strconv.Atoi(r[3])
			lat, _ := strconv.ParseInt(r[5], 10, 64)
			b, _ := strconv.Atoi(r[6])
			o := obs{at: time.Duration(at), op: r[2], status: st, errKind: r[4], latency: time.Duration(lat), bytes: b}
			if len(r) > 7 { // столбец x_cache есть только в новых raw.csv
				o.xcache = r[7]
			}
			rows = append(rows, o)
		}
		var p params
		pb, err := os.ReadFile(filepath.Join(filepath.Dir(f), "params.json"))
		if err != nil {
			return err
		}
		if err := json.Unmarshal(pb, &p); err != nil {
			return err
		}
		totalSecs += p.MeasuredSeconds
		emit(label, summarize(rows, p.MeasuredSeconds))
		all = append(all, rows...)
	}
	emit("all", summarize(all, totalSecs))
	if len(cacheMD) > 0 {
		// Столбцы cache_* добавляются в конец, только если в серии был заголовок X-Cache: для старых
		// каталогов (baseline) summary.csv и summary.md остаются байт в байт прежними.
		header = append(header, "cache_hits", "cache_misses", "cache_bypass", "cache_hit_rate")
		md.WriteString("\nX-Cache по ответам get (окно измерения):\n\n| Повтор | hit | miss | bypass | hit rate |\n|---|---:|---:|---:|---:|\n")
		md.WriteString(strings.Join(cacheMD, "\n") + "\n")
	} else {
		for i := range csvRows {
			csvRows[i] = csvRows[i][:len(csvRows[i])-4]
		}
	}
	if err := writeCSV(filepath.Join(dir, "summary.csv"), header, csvRows); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "summary.md"), []byte(md.String()), 0o644); err != nil {
		return err
	}
	fmt.Print(md.String())
	return nil
}
