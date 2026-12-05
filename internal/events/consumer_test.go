package events_test

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/cache"
	"github.com/adilbek/catalog-sis2/internal/cache/cachetest"
	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/events"
)

var bg = context.Background()

func msg(eid, pid, ver int64, typ string) events.Message {
	return events.Message{EventID: eid, Type: typ, ProductID: pid, Version: ver, OccurredAt: time.Now().UTC()}
}

func rec(t *testing.T, off int64, m events.Message) events.Record {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return events.Record{Value: b, Offset: off}
}

func TestPlanCollapsesAndSkipsCreated(t *testing.T) {
	todo, created, collapsed := events.Plan([]events.Message{
		msg(1, 10, 1, events.TypeCreated),
		msg(2, 10, 2, events.TypeUpdated),
		msg(3, 7, 4, events.TypeUpdated),
		msg(4, 7, 3, events.TypeUpdated), // переупорядочено: меньшая версия после большей
		msg(5, 7, 4, events.TypeUpdated), // дубликат
		msg(6, 7, 5, events.TypeHidden),
		msg(7, 99, 1, events.TypeCreated),
	})
	want := [][2]int64{{7, 5}, {10, 2}}
	if len(todo) != len(want) || todo[0] != want[0] || todo[1] != want[1] || created != 2 || collapsed != 3 {
		t.Fatalf("plan=%v created=%d collapsed=%d", todo, created, collapsed)
	}
}

// Любая перестановка и дублирование событий даёт в Redis одно и то же состояние, а старая карточка,
// которую читатель пытается положить после обработки, не записывается.
func TestHandlerIdempotentUnderDuplicatesAndReorder(t *testing.T) {
	base := []events.Message{
		msg(1, 1, 2, events.TypeUpdated), msg(2, 1, 3, events.TypeUpdated), msg(3, 1, 4, events.TypeHidden),
		msg(4, 2, 2, events.TypeUpdated), msg(5, 3, 1, events.TypeCreated), msg(6, 2, 3, events.TypeUpdated),
	}
	want := map[int64][2]int64{1: {cache.KindTombstone, 4}, 2: {cache.KindTombstone, 3}, 3: {0, 0}}
	rng := rand.New(rand.NewSource(7))
	for trial := 0; trial < 100; trial++ {
		b := cachetest.NewBackend()
		c := cache.New(b, cache.Options{})
		h := events.NewHandler(c)
		seq := append([]events.Message(nil), base...)
		for i := 0; i < 4; i++ {
			seq = append(seq, base[rng.Intn(len(base))])
		}
		rng.Shuffle(len(seq), func(i, j int) { seq[i], seq[j] = seq[j], seq[i] })
		// Доставка случайными порциями, каждая порция — дважды (повторная доставка после сбоя коммита).
		for len(seq) > 0 {
			k := 1 + rng.Intn(len(seq))
			for rep := 0; rep < 2; rep++ {
				if err := h.Handle(bg, seq[:k]); err != nil {
					t.Fatal(err)
				}
			}
			seq = seq[k:]
		}
		for id, w := range want {
			kind, ver := b.State(cache.Key(id))
			if int64(kind) != w[0] || ver != w[1] {
				t.Fatalf("trial %d id %d: %c%d, ожидалось %c%d", trial, id, kind, ver, rune(w[0]), w[1])
			}
		}
		c.Fill(bg, 2, &domain.Product{ID: 2, Version: 2, Status: domain.StatusActive})
		if _, ver := b.State(cache.Key(2)); ver != 3 {
			t.Fatalf("старая карточка записалась после инвалидации: версия %d", ver)
		}
	}
}

// fakeSource — Source в памяти: отдаёт порции, запоминает коммиты, может сбоить на коммите.
type fakeSource struct {
	mu        sync.Mutex
	batches   [][]events.Record
	next      int
	committed int64 // offset последней закоммиченной записи
	failNext  bool  // следующий Commit вернёт ошибку
	done      int
}

func (s *fakeSource) Poll(context.Context) ([]events.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.next >= len(s.batches) {
		return nil, nil
	}
	b := s.batches[s.next]
	s.next++
	return b, nil
}

func (s *fakeSource) Commit(_ context.Context, recs []events.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failNext {
		s.failNext = false
		s.next-- // как Kafka после неудачного коммита и перезапуска: порция придёт снова
		return errors.New("commit failed")
	}
	s.committed = recs[len(recs)-1].Offset
	return nil
}

func (s *fakeSource) Done() { s.mu.Lock(); s.done++; s.mu.Unlock() }

// Пока Redis недоступен, offset не коммитится; после восстановления порция обрабатывается и коммитится.
// Неудачный коммит ведёт к повторной доставке, которая ничего не портит. Неразборчивая запись пропускается.
func TestConsumerCommitsOnlyAfterProcessing(t *testing.T) {
	b := cachetest.NewBackend()
	c := cache.New(b, cache.Options{})
	src := &fakeSource{batches: [][]events.Record{
		{rec(t, 0, msg(1, 5, 2, events.TypeUpdated)), rec(t, 1, msg(2, 6, 2, events.TypeUpdated))},
		{rec(t, 2, msg(3, 5, 3, events.TypeUpdated)), {Value: []byte("{garbage"), Offset: 3}},
	}}
	cons := events.NewConsumer(src, events.NewHandler(c), events.ConsumerOptions{BackoffMin: time.Millisecond, BackoffMax: 5 * time.Millisecond})

	b.Fail.Store(true)
	go func() { time.Sleep(30 * time.Millisecond); b.Fail.Store(false) }()
	if src.committed != 0 {
		t.Fatal("ничего не должно быть закоммичено до обработки")
	}
	if n, err := cons.Step(bg); err != nil || n != 2 {
		t.Fatalf("первая порция: n=%d err=%v", n, err)
	}
	if src.committed != 1 {
		t.Fatalf("после обработки закоммичен offset %d, ожидался 1", src.committed)
	}
	if s := cons.Stats(); s.Handler.Errors == 0 {
		t.Fatal("ожидались неудачные попытки при недоступном Redis")
	}
	src.failNext = true
	if _, err := cons.Step(bg); err == nil {
		t.Fatal("ожидалась ошибка коммита")
	}
	if src.committed != 1 {
		t.Fatal("неудачный коммит не должен сдвигать offset")
	}
	if _, err := cons.Step(bg); err != nil { // повторная доставка той же порции
		t.Fatal(err)
	}
	if src.committed != 3 {
		t.Fatalf("offset %d, ожидался 3", src.committed)
	}
	if kind, ver := b.State(cache.Key(5)); kind != cache.KindTombstone || ver != 3 {
		t.Fatalf("товар 5: %c%d", kind, ver)
	}
	s := cons.Stats()
	if s.Malformed != 2 || s.Commits != 2 || s.CommitErrors != 1 || src.done != 3 {
		t.Fatalf("счётчики: %+v done=%d", s, src.done)
	}
}

// Отмена контекста во время повторов (остановка pod при недоступном Redis): offset не коммитится.
func TestConsumerCancelDoesNotCommit(t *testing.T) {
	b := cachetest.NewBackend()
	b.Fail.Store(true)
	src := &fakeSource{batches: [][]events.Record{{rec(t, 0, msg(1, 5, 2, events.TypeUpdated))}}}
	cons := events.NewConsumer(src, events.NewHandler(cache.New(b, cache.Options{})), events.ConsumerOptions{BackoffMin: time.Millisecond, BackoffMax: 2 * time.Millisecond})
	ctx, cancel := context.WithTimeout(bg, 20*time.Millisecond)
	defer cancel()
	if _, err := cons.Step(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ожидалась отмена, получено %v", err)
	}
	if src.committed != 0 || cons.Stats().Commits != 0 {
		t.Fatal("offset закоммичен без обработки")
	}
}

func TestDecodeRejectsInvalid(t *testing.T) {
	for _, s := range []string{`{}`, `{"event_id":1,"type":"product.updated","product_id":0,"version":1}`,
		`{"event_id":1,"type":"x","product_id":1,"version":1}`, `[]`} {
		if _, err := events.Decode([]byte(s)); err == nil {
			t.Errorf("%s должен отклоняться", s)
		}
	}
	if _, err := events.Decode([]byte(`{"event_id":3,"type":"product.hidden","product_id":4,"version":2}`)); err != nil {
		t.Fatal(err)
	}
}
