package main

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// quantile — тот же метод, что в cmd/loadgen: ближайший ранг (ceil(q*n)-1) по отсортированному срезу.
func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(q*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	return sorted[i]
}

// Obs — одно измерение.
type Obs struct {
	Group   string
	Offset  time.Duration // от начала окна замера
	Latency time.Duration
	Err     bool
	Empty   bool // claim без строк: в латентности не входит
}

// GroupStat — итог по группе операций.
type GroupStat struct {
	Group    string  `json:"group"`
	Requests int     `json:"requests"`
	Errors   int     `json:"errors"`
	Empty    int     `json:"empty_claims,omitempty"`
	RPS      float64 `json:"rps"`
	P50      float64 `json:"p50_ms"`
	P95      float64 `json:"p95_ms"`
	P99      float64 `json:"p99_ms"`
	Max      float64 `json:"max_ms"`
}

// Summarize считает p50/p95/p99 по всем попыткам (включая ошибки, как loadgen), пустые claim исключает.
func Summarize(obs []Obs, groups []string, secs float64) []GroupStat {
	var out []GroupStat
	for _, g := range groups {
		s := GroupStat{Group: g}
		var v []float64
		for _, o := range obs {
			if o.Group != g {
				continue
			}
			if o.Empty {
				s.Empty++
				continue
			}
			s.Requests++
			if o.Err {
				s.Errors++
			}
			v = append(v, float64(o.Latency)/float64(time.Millisecond))
		}
		sort.Float64s(v)
		if secs > 0 {
			s.RPS = float64(s.Requests) / secs
		}
		s.P50, s.P95, s.P99 = quantile(v, .5), quantile(v, .95), quantile(v, .99)
		if len(v) > 0 {
			s.Max = v[len(v)-1]
		}
		out = append(out, s)
	}
	return out
}

// Snapshot — состояние для проверки сохранности недоставленных.
type Snapshot struct {
	PendingAll      int64  `json:"pending_all"`
	PendingAllMD5   string `json:"pending_all_md5"`
	PendingOld      int64  `json:"pending_old"`
	PendingOldMD5   string `json:"pending_old_md5"`
	ProcessedOld    int64  `json:"processed_old"`
	ProcessedNotOld int64  `json:"processed_not_old"`
	TotalRows       int64  `json:"total_rows"`
}

// Verify сверяет состояние до и после очистки. deleted — число удалённых строк.
// Возвращает список нарушений; пустой список — PASS.
func Verify(before, after Snapshot, deleted int64, expectedPendingOld int64) []string {
	var bad []string
	if before.PendingAll != after.PendingAll || before.PendingAllMD5 != after.PendingAllMD5 {
		bad = append(bad, fmt.Sprintf("недоставленные (все) изменились: %d/%s -> %d/%s", before.PendingAll, before.PendingAllMD5, after.PendingAll, after.PendingAllMD5))
	}
	if before.PendingOld != after.PendingOld || before.PendingOldMD5 != after.PendingOldMD5 {
		bad = append(bad, fmt.Sprintf("недоставленные старше порога изменились: %d/%s -> %d/%s", before.PendingOld, before.PendingOldMD5, after.PendingOld, after.PendingOldMD5))
	}
	if expectedPendingOld >= 0 && before.PendingOld != expectedPendingOld {
		bad = append(bad, fmt.Sprintf("недоставленных старше порога до очистки %d, ожидалось %d (seed)", before.PendingOld, expectedPendingOld))
	}
	if before.PendingOld == 0 {
		bad = append(bad, "проверка бессодержательна: старше порога нет недоставленных")
	}
	if after.ProcessedOld != 0 {
		bad = append(bad, fmt.Sprintf("обработанных старше порога осталось %d", after.ProcessedOld))
	}
	if before.ProcessedNotOld != after.ProcessedNotOld {
		bad = append(bad, fmt.Sprintf("обработанные не старше порога изменились: %d -> %d", before.ProcessedNotOld, after.ProcessedNotOld))
	}
	if deleted != before.ProcessedOld {
		bad = append(bad, fmt.Sprintf("удалено %d, ожидалось %d", deleted, before.ProcessedOld))
	}
	if after.TotalRows != before.TotalRows-deleted {
		bad = append(bad, fmt.Sprintf("всего строк после %d, ожидалось %d", after.TotalRows, before.TotalRows-deleted))
	}
	return bad
}
