package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestQuantileLikeLoadgen(t *testing.T) {
	v := make([]float64, 100)
	for i := range v {
		v[i] = float64(i + 1)
	}
	if got := quantile(v, .95); got != 95 {
		t.Fatalf("p95=%v", got)
	}
	if got := quantile(v, .99); got != 99 {
		t.Fatalf("p99=%v", got)
	}
	if got := quantile(v, .5); got != 50 {
		t.Fatalf("p50=%v", got)
	}
	if quantile(nil, .95) != 0 {
		t.Fatal("empty")
	}
	if quantile([]float64{7}, .99) != 7 {
		t.Fatal("single")
	}
}

func TestSummarizeSeparatesGroupsAndEmpty(t *testing.T) {
	ms := time.Millisecond
	obs := []Obs{
		{Group: "a", Latency: 1 * ms}, {Group: "a", Latency: 3 * ms, Err: true}, {Group: "a", Latency: 2 * ms},
		{Group: "b", Latency: 10 * ms}, {Group: "b", Empty: true},
	}
	s := Summarize(obs, []string{"a", "b"}, 2)
	if s[0].Requests != 3 || s[0].Errors != 1 || s[0].RPS != 1.5 || s[0].Max != 3 || s[0].P50 != 2 {
		t.Fatalf("a: %+v", s[0])
	}
	if s[1].Requests != 1 || s[1].Empty != 1 || s[1].P99 != 10 {
		t.Fatalf("b: %+v", s[1])
	}
}

func testLayout() Layout {
	return NewLayout(1, 14_000, time.Date(2026, 11, 27, 20, 0, 0, 0, time.UTC))
}

func TestGenDeterministic(t *testing.T) {
	a, b := testLayout(), testLayout()
	for _, i := range []int64{0, 1, 777, 13_999} {
		x, y := a.Gen(i), b.Gen(i)
		if x.Payload != y.Payload || x.AggregateID != y.AggregateID || !x.CreatedAt.Equal(y.CreatedAt) || x.Attempts != y.Attempts ||
			(x.ProcessedAt == nil) != (y.ProcessedAt == nil) {
			t.Fatalf("i=%d не детерминирован", i)
		}
	}
	if a.Gen(5).ID != 6 {
		t.Fatal("id = i+1")
	}
}

func TestGenProfile(t *testing.T) {
	l := NewLayout(1, 200_000, time.Date(2026, 11, 27, 20, 0, 0, 0, time.UTC))
	var pendOld, pendRecent, procOld, oldNoPendingZone int
	var last time.Time
	var minLen, maxLen = 1 << 30, 0
	for i := int64(0); i < l.Events; i++ {
		e := l.Gen(i)
		if e.CreatedAt.Before(last) {
			t.Fatal("created_at должен не убывать")
		}
		last = e.CreatedAt
		if len(e.Payload) < minLen {
			minLen = len(e.Payload)
		}
		if len(e.Payload) > maxLen {
			maxLen = len(e.Payload)
		}
		if !json.Valid([]byte(e.Payload)) {
			t.Fatal("payload не JSON")
		}
		old := e.CreatedAt.Before(l.Cutoff)
		switch {
		case e.ProcessedAt == nil && old:
			pendOld++
			if e.Attempts != MaxPoisonAttempts {
				t.Fatal("старое недоставленное должно иметь attempts=5")
			}
			if e.CreatedAt.Before(l.Cutoff.AddDate(0, 0, -3)) {
				oldNoPendingZone++
			}
		case e.ProcessedAt == nil:
			pendRecent++
		case old:
			procOld++
		}
		if e.ProcessedAt != nil && e.ProcessedAt.Before(e.CreatedAt) {
			t.Fatal("processed_at раньше created_at")
		}
	}
	if pendOld == 0 || oldNoPendingZone != 0 || pendRecent == 0 || procOld == 0 {
		t.Fatalf("pendOld=%d вне зоны=%d pendRecent=%d procOld=%d", pendOld, oldNoPendingZone, pendRecent, procOld)
	}
	if minLen < 350 || maxLen > 550 {
		t.Fatalf("размер payload %d..%d вне 350..550", minLen, maxLen)
	}
	if !l.Cutoff.Equal(time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("cutoff=%v", l.Cutoff)
	}
}

func TestVerifyPreservation(t *testing.T) {
	before := Snapshot{PendingAll: 10, PendingAllMD5: "a", PendingOld: 3, PendingOldMD5: "b", ProcessedOld: 100, ProcessedNotOld: 50, TotalRows: 160}
	after := Snapshot{PendingAll: 10, PendingAllMD5: "a", PendingOld: 3, PendingOldMD5: "b", ProcessedOld: 0, ProcessedNotOld: 50, TotalRows: 60}
	if bad := Verify(before, after, 100, 3); len(bad) != 0 {
		t.Fatalf("ожидался PASS: %v", bad)
	}
	lost := after
	lost.PendingOld, lost.PendingOldMD5, lost.PendingAll, lost.PendingAllMD5, lost.TotalRows = 2, "x", 9, "y", 59
	if bad := Verify(before, lost, 101, 3); len(bad) < 2 {
		t.Fatalf("потеря недоставленных должна ловиться: %v", bad)
	}
	left := after
	left.ProcessedOld = 5
	if len(Verify(before, left, 95, 3)) == 0 {
		t.Fatal("оставшиеся старые обработанные должны ловиться")
	}
	if len(Verify(before, after, 100, 4)) == 0 {
		t.Fatal("несовпадение с seed должно ловиться")
	}
	empty := before
	empty.PendingOld = 0
	if len(Verify(empty, after, 100, -1)) == 0 {
		t.Fatal("пустая проверка недопустима")
	}
}

func TestRedactAndPartitionName(t *testing.T) {
	if got := redact("dial postgres://u:secret@h:1/db failed"); got != "dial postgres://<скрыто> failed" {
		t.Fatal(got)
	}
	if PartitionName(time.Date(2026, 11, 7, 5, 0, 0, 0, time.UTC)) != "outbox_events_p20261107" {
		t.Fatal("имя партиции")
	}
	l := testLayout()
	n := partNames(l)
	if n[0] != "outbox_events_p20261113" || n[len(n)-1] != "outbox_events_p20261201" {
		t.Fatalf("%v", n)
	}
}

func TestDayBoundsAndDaysAhead(t *testing.T) {
	name, from, to := DayBounds(time.Date(2026, 12, 1, 23, 59, 59, 0, time.FixedZone("x", 5*3600)))
	// 23:59 в UTC+5 = 18:59 UTC того же дня
	if name != "outbox_events_p20261201" || !from.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) || !to.Equal(from.AddDate(0, 0, 1)) {
		t.Fatalf("%s %v %v", name, from, to)
	}
	// граница полуночи UTC относится к новому дню
	if n, _, _ := DayBounds(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)); n != "outbox_events_p20261202" {
		t.Fatal(n)
	}
	d := DaysAhead(time.Date(2026, 12, 30, 15, 0, 0, 0, time.UTC), 3)
	if len(d) != 4 || PartitionName(d[0]) != "outbox_events_p20261230" || PartitionName(d[3]) != "outbox_events_p20270102" {
		t.Fatalf("%v", d)
	}
	if len(DaysAhead(time.Now(), 0)) != 1 {
		t.Fatal("ahead=0 даёт один день")
	}
}

func TestPlanPartitions(t *testing.T) {
	plan := "Append\n -> Seq Scan on outbox_events_p20261201 outbox_events_1\n -> Index Scan using x on outbox_events_p20261201\n  Subplans Removed: 5"
	got := planPartitions(plan)
	if len(got) != 1 || got[0] != "outbox_events_p20261201" {
		t.Fatalf("%v", got)
	}
}
