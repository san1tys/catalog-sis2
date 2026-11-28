package main

import (
	"fmt"
	"strings"
	"time"
)

// Профиль данных outbox (S3). Всё детерминировано: событие i зависит только от i, seed и якоря времени.
const (
	// HistoryDays — длина истории; события равномерно распределены на [anchor-14d, anchor).
	HistoryDays = 14
	// Aggregates — число различных aggregate_id.
	Aggregates = 50000
	// MaxPoisonAttempts — событие с таким числом попыток считается «недоставляемым» и релеем не берётся.
	MaxPoisonAttempts = 5
	// CutoffDays — порог очистки: удаляются обработанные события старше anchorDay-7 суток (UTC, полночь).
	CutoffDays = 7
)

var eventTypes = []string{"product.created", "product.updated", "product.hidden", "price.changed", "stock.changed"}

// Event — строка outbox_events.
type Event struct {
	ID          int64
	AggregateID int64
	EventType   string
	Payload     string
	CreatedAt   time.Time
	ProcessedAt *time.Time
	Attempts    int32
}

func mix(x uint64) uint64 { // splitmix64
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func unit(x uint64) float64 { return float64(x>>11) / float64(1<<53) }

// Payload строит JSON ~400 байт, детерминированно по (seed, n).
func Payload(seed uint64, n int64) string {
	h := mix(seed ^ uint64(n)*0x2545f4914f6cdd1d)
	var pad strings.Builder
	for k := 0; pad.Len() < 240; k++ {
		fmt.Fprintf(&pad, "%016x", mix(h+uint64(k)))
	}
	return fmt.Sprintf(`{"v":1,"order_id":%d,"customer":"c-%08x","currency":"KZT","amount_minor":%d,"items":[{"sku":"S%06d","qty":%d},{"sku":"S%06d","qty":%d}],"trace":"%s"}`,
		n, h&0xffffffff, 1000+h%900000, h>>8&0xfffff, 1+h>>32&7, h>>12&0xfffff, 1+h>>40&7, pad.String()[:240])
}

// Layout — параметры генерации.
type Layout struct {
	Seed     uint64
	Events   int64     // всего событий
	Anchor   time.Time // «сейчас» на момент seed (UTC, усечено до секунды)
	Cutoff   time.Time // порог очистки: полночь UTC (anchorDay - CutoffDays)
	StartsAt time.Time // anchor - 14 суток
}

func NewLayout(seed uint64, events int64, anchor time.Time) Layout {
	anchor = anchor.UTC().Truncate(time.Second)
	day := anchor.Truncate(24 * time.Hour)
	return Layout{Seed: seed, Events: events, Anchor: anchor,
		Cutoff: day.AddDate(0, 0, -CutoffDays), StartsAt: anchor.AddDate(0, 0, -HistoryDays)}
}

func (l Layout) step() time.Duration { return (l.Anchor.Sub(l.StartsAt)) / time.Duration(l.Events) }

// PendingProbability — вероятность того, что событие ещё не доставлено, по возрасту (в часах от anchor).
// Старше порога очистки «недоставленные» есть только в трёх днях перед порогом (poison, attempts=5);
// более старые дни полностью обработаны: их партиции можно отбросить целиком.
func (l Layout) PendingProbability(created time.Time) float64 {
	age := l.Anchor.Sub(created)
	switch {
	case age < 24*time.Hour:
		return 0.35
	case age < 48*time.Hour:
		return 0.10
	case age < 72*time.Hour:
		return 0.01
	case created.Before(l.Cutoff) && !created.Before(l.Cutoff.AddDate(0, 0, -3)):
		return 0.004
	}
	return 0
}

// Gen возвращает i-е событие (0 <= i < Events). id = i+1.
func (l Layout) Gen(i int64) Event {
	h := mix(l.Seed ^ uint64(i)*0x9e3779b97f4a7c15)
	created := l.StartsAt.Add(time.Duration(i) * l.step()).Truncate(time.Microsecond)
	ev := Event{
		ID:          i + 1,
		AggregateID: 1 + int64(mix(h+1)%Aggregates),
		EventType:   eventTypes[mix(h+2)%uint64(len(eventTypes))],
		Payload:     Payload(l.Seed, i+1),
		CreatedAt:   created,
	}
	if unit(mix(h+3)) < l.PendingProbability(created) {
		if created.Before(l.Cutoff) {
			ev.Attempts = MaxPoisonAttempts
		}
		return ev
	}
	p := created.Add(50*time.Millisecond + time.Duration(mix(h+4)%120000)*time.Millisecond)
	if p.After(l.Anchor) {
		p = l.Anchor
	}
	ev.ProcessedAt = &p
	ev.Attempts = 1
	return ev
}

// DayName — имя дневной партиции.
func PartitionName(day time.Time) string { return "outbox_events_p" + day.UTC().Format("20060102") }
