package events

import (
	"testing"
	"time"
)

// Регрессия: Timestamp записи не должен быть временем события. franz-go отсчитывает RecordDeliveryTimeout от
// Timestamp, и старые события из outbox (накопленные при недоступной Kafka) истекали бы, не дойдя до брокера.
func TestRecordTimestampIsNotEventTime(t *testing.T) {
	m := Message{EventID: 5, Type: TypeUpdated, ProductID: 42, Version: 3, OccurredAt: time.Now().Add(-10 * time.Minute)}
	r, err := toRecord(m)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Timestamp.IsZero() {
		t.Fatalf("Timestamp задан: %s", r.Timestamp)
	}
	if string(r.Key) != "42" {
		t.Fatalf("ключ %q", r.Key)
	}
	got, err := Decode(r.Value)
	if err != nil || got.EventID != 5 || got.Version != 3 || !got.OccurredAt.Equal(m.OccurredAt) {
		t.Fatalf("тело: %+v %v", got, err)
	}
}
