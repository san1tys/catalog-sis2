package main

import (
	"fmt"
	"math/rand"
	"strconv"
	"testing"
	"time"
)

func TestParseStages(t *testing.T) {
	st, err := parseStages("200/25@90s, 400/50@1m30s,0/5@10s")
	if err != nil {
		t.Fatal(err)
	}
	want := []stageSpec{{200, 25, 90 * time.Second}, {400, 50, 90 * time.Second}, {0, 5, 10 * time.Second}}
	if fmt.Sprint(st) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", st, want)
	}
	for _, bad := range []string{"", "200@90s", "200/25", "200/25@0s", "-1/2@1s", "a/2@1s", "1/2@x", "NaN/1@1s", "1/Inf@1s", "200/25@90s,"} {
		if _, err := parseStages(bad); err == nil {
			t.Errorf("%q: ожидалась ошибка", bad)
		}
	}
}

// ticks перечисляет все отправки потока по расписанию так же, как диспетчер loadgen.
func ticks(s *schedule, rate func(stageSpec) float64) []time.Duration {
	var res []time.Duration
	off, ok := s.first(rate)
	for ok {
		res = append(res, off)
		off, ok = s.after(off, rate)
	}
	return res
}

func TestScheduleTicksPerStage(t *testing.T) {
	read := func(s stageSpec) float64 { return s.Read }
	write := func(s stageSpec) float64 { return s.Write }
	// прогрев 1 с идёт с темпом первой ступени; ступень 2 без чтений; ступень 3 без записей.
	sch := newSchedule(time.Second, []stageSpec{{10, 2, 2 * time.Second}, {0, 1, time.Second}, {40, 0, 1500 * time.Millisecond}})
	if sch.total() != 5500*time.Millisecond {
		t.Fatalf("total %v", sch.total())
	}
	count := func(ts []time.Duration) map[int]int {
		m := map[int]int{}
		for i, x := range ts {
			if i > 0 && x <= ts[i-1] {
				t.Fatalf("отправки не возрастают: %v после %v", x, ts[i-1])
			}
			if x < 0 || x >= sch.total() {
				t.Fatalf("отправка %v вне [0, %v)", x, sch.total())
			}
			m[sch.index(x)]++
		}
		return m
	}
	rt := ticks(sch, read)
	if rt[0] != 0 {
		t.Fatalf("первое чтение в %v, ожидалось 0 (начало прогрева)", rt[0])
	}
	// ступень 0 вместе с прогревом: 3 с × 10/с; ступень 2: 1,5 с × 40/с, начинается ровно на границе 4 с.
	if got := count(rt); got[0] != 30 || got[1] != 0 || got[2] != 60 {
		t.Fatalf("чтения по ступеням %v, ожидалось 30/0/60", got)
	}
	if rt[30] != 4*time.Second {
		t.Fatalf("первое чтение ступени 3 в %v, ожидалось 4s (без паузы и без опоздания)", rt[30])
	}
	wt := ticks(sch, write)
	if got := count(wt); got[0] != 6 || got[1] != 1 || got[2] != 0 {
		t.Fatalf("записи по ступеням %v, ожидалось 6/1/0", got)
	}
	if wt[6] != 3*time.Second {
		t.Fatalf("первая запись ступени 2 в %v, ожидалось 3s", wt[6])
	}
	// стадии измерения нумеруются с 1, прогрев относится к первой ступени, после конца — -1.
	if sch.index(500*time.Millisecond) != 0 || sch.index(3*time.Second) != 1 || sch.index(5500*time.Millisecond) != -1 {
		t.Fatal("index: неверная граница ступеней")
	}
	ps := sch.params()
	if len(ps) != 3 || ps[0].StartS != 0 || ps[1].StartS != 2 || ps[2].StartS != 3 || ps[2].DurationS != 1.5 {
		t.Fatalf("params %+v", ps)
	}
}

func TestScheduleContinuousAcrossRateChange(t *testing.T) {
	// медленная ступень → быстрая: интервал медленной не переносится через границу (нет «дыры» в начале быстрой).
	rate := func(s stageSpec) float64 { return s.Read }
	sch := newSchedule(0, []stageSpec{{3, 0, time.Second}, {1000, 0, time.Second}})
	ts := ticks(sch, rate)
	if len(ts) != 3+1000 {
		t.Fatalf("отправок %d, ожидалось 1003", len(ts))
	}
	if ts[3] != time.Second || ts[4]-ts[3] != time.Millisecond {
		t.Fatalf("переход: %v, %v", ts[3], ts[4])
	}
	if got := ticks(newSchedule(time.Second, []stageSpec{{0, 0, time.Second}}), rate); len(got) != 0 {
		t.Fatalf("при нулевом темпе отправок быть не должно: %v", got)
	}
	// первая ступень с нулевым темпом: прогрев пуст, отправки начинаются со второй ступени.
	sch = newSchedule(time.Second, []stageSpec{{0, 0, time.Second}, {2, 0, time.Second}})
	if ts := ticks(sch, rate); len(ts) != 2 || ts[0] != 2*time.Second {
		t.Fatalf("got %v", ts)
	}
}

// legacyWrites — копия прежнего цикла писателя (до выноса в writeGen): метод, путь и тело по порядку.
func legacyWrites(seed, maxID int64, hiddenPct, repeat, n int) []string {
	rng := rand.New(rand.NewSource(seed*1000 + 999))
	updID := maxID
	hideID := int64(1)
	var seq int
	var res []string
	for i := 0; i < n; i++ {
		seq++
		switch r := rng.Intn(100); {
		case r < 70:
			body := fmt.Sprintf(`{"category_id":%d,"brand_id":%d,"title":"Load product %d-%d","description":"created by loadgen","price_minor":%d,"currency":"KZT","in_stock":true,"attributes":{"color":"black"},"image_keys":["products/lg.jpg"]}`,
				2+rng.Intn(19), 1+rng.Intn(50), repeat, seq, 10000+rng.Intn(9900)*100)
			res = append(res, "create POST /v1/admin/products "+body+" key=lg-"+strconv.Itoa(repeat)+"-"+strconv.Itoa(seq))
		case r < 95:
			updID = prevActive(updID, hiddenPct)
			body := fmt.Sprintf(`{"price_minor":%d}`, 10000+rng.Intn(9900)*100)
			res = append(res, "update PATCH /v1/admin/products/"+strconv.FormatInt(updID, 10)+" "+body)
			updID--
			if updID < maxID/2 {
				updID = maxID
			}
		default:
			hideID = nextActive(hideID, maxID/2, hiddenPct)
			res = append(res, "hide DELETE /v1/admin/products/"+strconv.FormatInt(hideID, 10))
			hideID++
		}
	}
	return res
}

func TestWriteGenMatchesLegacy(t *testing.T) {
	const n = 5000
	want := legacyWrites(1, 1030927, 3, 2, n)
	g := newWriteGen(1, 1030927, 3, 2)
	for i := 0; i < n; i++ {
		w := g.next()
		var got string
		switch w.op {
		case "create":
			got = w.op + " " + w.method + " " + w.path + " " + string(w.body) + " key=" + w.hdr["Idempotency-Key"]
		case "update":
			got = w.op + " " + w.method + " " + w.path + " " + string(w.body)
			if w.hdr["If-Match"] != `"1"` {
				t.Fatal("update без If-Match 1")
			}
		default:
			got = w.op + " " + w.method + " " + w.path
			if w.body != nil {
				t.Fatal("у hide не должно быть тела")
			}
		}
		if got != want[i] {
			t.Fatalf("запись %d: %q, ожидалось %q", i+1, got, want[i])
		}
	}
}

func TestSummarizeStages(t *testing.T) {
	sch := newSchedule(0, []stageSpec{{10, 2, 2 * time.Second}, {20, 0, time.Second}})
	ms := time.Millisecond
	rows := []obs{
		{op: "get", stage: 1, latency: 2 * ms}, {op: "get", stage: 1, latency: 4 * ms},
		{op: "get", stage: 1, errKind: "dropped_client_limit"}, {op: "create", stage: 1, latency: 3 * ms},
		{op: "search", stage: 2, latency: 5 * ms}, {op: "get", stage: 2, status: 503, errKind: "http_503", latency: ms},
	}
	ss := summarizeStages(sch, rows)
	if len(ss) != 2 {
		t.Fatalf("ступеней %d", len(ss))
	}
	if ss[0].ReadsOKRPS != 1 || ss[0].WritesOKRPS != 0.5 || ss[0].Dropped != 1 || ss[0].ReadRate != 10 {
		t.Fatalf("ступень 1: %+v", ss[0])
	}
	if ss[1].ReadsOKRPS != 1 || ss[1].WritesOKRPS != 0 || ss[1].Dropped != 0 || ss[1].StartS != 2 {
		t.Fatalf("ступень 2: %+v", ss[1])
	}
	for _, o := range ss[1].Operations {
		if o.Operation == "READS" && (o.Errors != 1 || o.ErrKinds["http_503"] != 1) {
			t.Fatalf("ошибки ступени 2: %+v", o)
		}
	}
}
