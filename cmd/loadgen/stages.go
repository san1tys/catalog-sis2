package main

// Ступенчатая нагрузка (-stages) и генератор записей. Без -stages loadgen работает как раньше:
// writeGen выдаёт ту же последовательность записей, что и прежний встроенный цикл писателя.

import (
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"time"
)

// stageSpec — одна ступень: темп чтений и записей (в секунду) и длительность.
type stageSpec struct {
	Read, Write float64
	Dur         time.Duration
}

// parseStages разбирает "READ/WRITE@DUR,READ/WRITE@DUR,..." (например "200/25@90s,400/50@90s").
func parseStages(s string) ([]stageSpec, error) {
	var res []stageSpec
	for i, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		rates, dur, ok := strings.Cut(part, "@")
		if !ok {
			return nil, fmt.Errorf("ступень %d %q: нужен формат READ/WRITE@DUR", i+1, part)
		}
		rs, ws, ok := strings.Cut(rates, "/")
		if !ok {
			return nil, fmt.Errorf("ступень %d %q: нужен формат READ/WRITE@DUR", i+1, part)
		}
		r, err1 := strconv.ParseFloat(strings.TrimSpace(rs), 64)
		w, err2 := strconv.ParseFloat(strings.TrimSpace(ws), 64)
		d, err3 := time.ParseDuration(strings.TrimSpace(dur))
		if err1 != nil || err2 != nil || err3 != nil {
			return nil, fmt.Errorf("ступень %d %q: неверное число или длительность", i+1, part)
		}
		if r < 0 || w < 0 || d <= 0 || r != r || w != w || r > 1e6 || w > 1e6 {
			return nil, fmt.Errorf("ступень %d %q: темп должен быть от 0 до 1e6, длительность > 0", i+1, part)
		}
		res = append(res, stageSpec{Read: r, Write: w, Dur: d})
	}
	return res, nil
}

// schedule — ступени на шкале от старта нагрузки: прогрев [0, warmup) идёт с темпом первой ступени,
// ступень i занимает [start(i), ends[i]), ступени следуют подряд.
type schedule struct {
	warmup time.Duration
	stages []stageSpec
	ends   []time.Duration
}

func newSchedule(warmup time.Duration, st []stageSpec) *schedule {
	s := &schedule{warmup: warmup, stages: st}
	acc := warmup
	for _, x := range st {
		acc += x.Dur
		s.ends = append(s.ends, acc)
	}
	return s
}

func (s *schedule) total() time.Duration { return s.ends[len(s.ends)-1] }

func (s *schedule) start(i int) time.Duration {
	if i == 0 {
		return s.warmup
	}
	return s.ends[i-1]
}

// index — номер ступени (с 0) для смещения от старта нагрузки; прогрев относится к ступени 0; после конца — -1.
func (s *schedule) index(off time.Duration) int {
	for i, e := range s.ends {
		if off < e {
			return i
		}
	}
	return -1
}

// first — время первой отправки для потока с темпом rate (0 — с начала прогрева, если у первой ступени темп > 0).
func (s *schedule) first(rate func(stageSpec) float64) (time.Duration, bool) {
	for i, x := range s.stages {
		if rate(x) > 0 {
			if i == 0 {
				return 0, true
			}
			return s.start(i), true
		}
	}
	return 0, false
}

// after — следующая отправка после off. Интервал берётся по ступени, в которую попал off; переход на следующую
// ступень не откладывается дольше её начала. Ступени с нулевым темпом пропускаются.
func (s *schedule) after(off time.Duration, rate func(stageSpec) float64) (time.Duration, bool) {
	i := s.index(off)
	if i < 0 {
		return 0, false
	}
	if r := rate(s.stages[i]); r > 0 {
		// k-я отправка ступени — base + k/r от её начала (без накопления ошибки округления интервала).
		base := s.start(i)
		if i == 0 {
			base = 0 // первая ступень начинается вместе с прогревом
		}
		k := math.Round(float64(off-base)*r/float64(time.Second)) + 1
		n := base + time.Duration(k*float64(time.Second)/r)
		if n > s.ends[i] {
			n = s.ends[i]
		}
		if n >= s.total() {
			return 0, false
		}
		if j := s.index(n); j != i && rate(s.stages[j]) <= 0 {
			return s.nextActive(j, rate)
		}
		return n, true
	}
	return s.nextActive(i+1, rate)
}

func (s *schedule) nextActive(from int, rate func(stageSpec) float64) (time.Duration, bool) {
	for j := from; j < len(s.stages); j++ {
		if rate(s.stages[j]) > 0 {
			return s.start(j), true
		}
	}
	return 0, false
}

// stageParam — ступень в params.json; start_offset_s — от начала окна измерения (measure_start_unix_ms).
type stageParam struct {
	Stage     int     `json:"stage"`
	ReadRate  float64 `json:"read_rate_per_sec"`
	WriteRate float64 `json:"write_rate_per_sec"`
	StartS    float64 `json:"start_offset_s"`
	DurationS float64 `json:"duration_s"`
}

func (s *schedule) params() []stageParam {
	var res []stageParam
	for i, x := range s.stages {
		res = append(res, stageParam{Stage: i + 1, ReadRate: x.Read, WriteRate: x.Write, StartS: (s.start(i) - s.warmup).Seconds(), DurationS: x.Dur.Seconds()})
	}
	return res
}

// stageSummary — итоги одной ступени: заданный и успешный темп, ошибки и задержки по операциям.
type stageSummary struct {
	stageParam
	ReadsOKRPS  float64  `json:"reads_ok_rps"`
	WritesOKRPS float64  `json:"writes_ok_rps"`
	Dropped     int      `json:"dropped_client_limit"`
	Operations  []opStat `json:"operations"`
}

func summarizeStages(s *schedule, rows []obs) []stageSummary {
	by := make([][]obs, len(s.stages)+1)
	for _, r := range rows {
		if r.stage >= 1 && r.stage <= len(s.stages) {
			by[r.stage] = append(by[r.stage], r)
		}
	}
	var res []stageSummary
	for i, p := range s.params() {
		secs := p.DurationS
		ss := stageSummary{stageParam: p, Operations: summarize(by[i+1], secs)}
		for _, r := range by[i+1] {
			if r.errKind == "dropped_client_limit" {
				ss.Dropped++
			}
		}
		for _, o := range ss.Operations {
			switch o.Operation {
			case "READS":
				ss.ReadsOKRPS = float64(o.Successes) / secs
			case "WRITES":
				ss.WritesOKRPS = float64(o.Successes) / secs
			}
		}
		res = append(res, ss)
	}
	return res
}

func (s stageSummary) text() string {
	var b strings.Builder
	fmt.Fprintf(&b, "stage %d [%5.0f..%5.0f s] target read %.0f/s write %.0f/s → ok read %.1f/s write %.1f/s dropped=%d",
		s.Stage, s.StartS, s.StartS+s.DurationS, s.ReadRate, s.WriteRate, s.ReadsOKRPS, s.WritesOKRPS, s.Dropped)
	for _, o := range s.Operations {
		if o.Operation == "READS" || o.Operation == "WRITES" {
			fmt.Fprintf(&b, " | %s err=%d p95=%.2f p99=%.2f ms", o.Operation, o.Errors, o.P95, o.P99)
		}
	}
	return b.String()
}

// writeReq — запрос записи: метод, путь, заголовки и тело.
type writeReq struct {
	op, method, path string
	hdr              map[string]string
	body             []byte
}

// writeGen — детерминированная последовательность записей: 70% create, 25% update (PATCH вниз от maxID, не ниже
// maxID/2), 5% hide (DELETE вверх от 1, не выше maxID/2). Порядок обращений к rng тот же, что у прежнего писателя.
type writeGen struct {
	rng           *rand.Rand
	maxID         int64
	hiddenPct     int
	repeat        int
	updID, hideID int64
	seq           int
}

func newWriteGen(seed, maxID int64, hiddenPct, repeat int) *writeGen {
	return &writeGen{rng: rand.New(rand.NewSource(seed*1000 + 999)), maxID: maxID, hiddenPct: hiddenPct, repeat: repeat, updID: maxID, hideID: 1}
}

func (g *writeGen) next() writeReq {
	g.seq++
	switch r := g.rng.Intn(100); {
	case r < 70:
		body := fmt.Sprintf(`{"category_id":%d,"brand_id":%d,"title":"Load product %d-%d","description":"created by loadgen","price_minor":%d,"currency":"KZT","in_stock":true,"attributes":{"color":"black"},"image_keys":["products/lg.jpg"]}`,
			2+g.rng.Intn(19), 1+g.rng.Intn(50), g.repeat, g.seq, 10000+g.rng.Intn(9900)*100)
		return writeReq{op: "create", method: "POST", path: "/v1/admin/products",
			hdr:  map[string]string{"Content-Type": "application/json", "X-Actor-Id": "loadgen", "Idempotency-Key": fmt.Sprintf("lg-%d-%d", g.repeat, g.seq)},
			body: []byte(body)}
	case r < 95:
		g.updID = prevActive(g.updID, g.hiddenPct)
		body := fmt.Sprintf(`{"price_minor":%d}`, 10000+g.rng.Intn(9900)*100)
		w := writeReq{op: "update", method: "PATCH", path: "/v1/admin/products/" + strconv.FormatInt(g.updID, 10),
			hdr: map[string]string{"Content-Type": "application/json", "If-Match": `"1"`}, body: []byte(body)}
		g.updID--
		if g.updID < g.maxID/2 {
			g.updID = g.maxID
		}
		return w
	default:
		g.hideID = nextActive(g.hideID, g.maxID/2, g.hiddenPct)
		w := writeReq{op: "hide", method: "DELETE", path: "/v1/admin/products/" + strconv.FormatInt(g.hideID, 10),
			hdr: map[string]string{"If-Match": `"1"`}}
		g.hideID++
		return w
	}
}
