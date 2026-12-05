package cache

import "context"

// Source — откуда сервис взял публичную карточку. Транспорт REST отдаёт его
// заголовком X-Cache; контракт gRPC не меняется (gRPC маркер не читает).
type Source string

const (
	SourceNone   Source = ""       // кэш не участвовал (админское чтение, ошибка валидации)
	SourceHit    Source = "hit"    // карточка из Redis, PostgreSQL не читался
	SourceMiss   Source = "miss"   // в Redis нет — прочитано из PostgreSQL (и, если найдено, записано в Redis)
	SourceBypass Source = "bypass" // кэш выключен или недоступен (ошибка/таймаут/bypass-окно) — чтение из PostgreSQL
)

// HeaderXCache — заголовок ответа REST с источником карточки.
const HeaderXCache = "X-Cache"

// Trace — ячейка, в которую сервис записывает источник ответа. Транспорт
// создаёт её до вызова сервиса и читает после: сервис синхронный, поэтому
// запись и чтение идут в одной горутине и синхронизация не нужна.
type Trace struct{ src Source }

// Source возвращает записанный источник (SourceNone, если сервис его не отметил).
func (t *Trace) Source() Source {
	if t == nil {
		return SourceNone
	}
	return t.src
}

type traceKey struct{}

// WithTrace возвращает контекст с пустой ячейкой источника.
func WithTrace(ctx context.Context) (context.Context, *Trace) {
	t := &Trace{}
	return context.WithValue(ctx, traceKey{}, t), t
}

// Mark записывает источник в ячейку контекста, если транспорт её создал.
func Mark(ctx context.Context, s Source) {
	if t, ok := ctx.Value(traceKey{}).(*Trace); ok {
		t.src = s
	}
}
