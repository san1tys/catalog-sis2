package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaConfig — подключение к Kafka (стенд: PLAINTEXT без аутентификации внутри kind-кластера).
type KafkaConfig struct {
	Brokers []string
	Topic   string
	Group   string        // для потребителя
	Timeout time.Duration // dial и запросов к брокеру (по умолчанию 3s)
}

func (c KafkaConfig) base() []kgo.Opt {
	t := c.Timeout
	if t <= 0 {
		t = 3 * time.Second
	}
	opts := []kgo.Opt{kgo.SeedBrokers(c.Brokers...), kgo.DialTimeout(t), kgo.RequestTimeoutOverhead(t),
		kgo.RetryBackoffFn(func(n int) time.Duration { return min(time.Duration(n)*100*time.Millisecond, time.Second) }),
		kgo.ClientID("catalog-events")}
	if os.Getenv("CATALOG_KAFKA_DEBUG") != "" { // подробный лог клиента franz-go в stderr (диагностика)
		opts = append(opts, kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelDebug, nil)))
	}
	return opts
}

// KafkaPublisher — Publisher поверх franz-go: acks=all, ключ записи — id товара (все события товара в одной
// партиции), не больше одного produce-запроса в полёте на брокер.
//
// Идемпотентный producer выключен намеренно. При нём franz-go не отменяет запись, запрос с которой уже ушёл брокеру
// и не получил ответа (иначе сломалась бы нумерация последовательности): если брокер падает в этот момент, Publish
// не возвращается ни по контексту, ни по RecordDeliveryTimeout, пока брокер не вернётся. На стенде relay так
// провисел все 95 с отказа Kafka, держа транзакцию claim с блокировками строк outbox. Без идемпотентности таймаут
// срабатывает всегда: транзакция откатывается, relay повторяет с паузой. Цена — возможные дубликаты в Kafka при
// повторе после таймаута; они допустимы (at-least-once, потребитель идемпотентен и не зависит от порядка).
type KafkaPublisher struct {
	cl    *kgo.Client
	topic string
}

func NewKafkaPublisher(c KafkaConfig, deliveryTimeout time.Duration) (*KafkaPublisher, error) {
	if c.Topic == "" {
		return nil, errors.New("kafka: topic не задан")
	}
	opts := append(c.base(), kgo.DefaultProduceTopic(c.Topic), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.DisableIdempotentWrite(),
		kgo.MaxProduceRequestsInflightPerBroker(1), kgo.ProducerLinger(0), kgo.RecordDeliveryTimeout(deliveryTimeout))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &KafkaPublisher{cl: cl, topic: c.Topic}, nil
}

// Publish отправляет батч и ждёт подтверждения всех записей.
//
// Timestamp записи НЕ задаётся (franz-go ставит время отправки): RecordDeliveryTimeout franz-go отсчитывает от
// Timestamp записи, и при Timestamp = occurred_at события, накопившиеся в outbox за время недоступности Kafka
// (старше таймаута), «истекали» сразу, не дойдя до брокера, — relay не мог разобрать очередь после восстановления
// (найдено прогоном отказа Kafka на стенде). Время события — в теле (occurred_at) и в заголовке occurred_at.
func (p *KafkaPublisher) Publish(ctx context.Context, msgs []Message) error {
	recs := make([]*kgo.Record, len(msgs))
	for i, m := range msgs {
		r, err := toRecord(m)
		if err != nil {
			return err
		}
		recs[i] = r
	}
	return p.cl.ProduceSync(ctx, recs...).FirstErr()
}

// toRecord — запись Kafka для сообщения: ключ — id товара, Timestamp не задан (см. Publish).
func toRecord(m Message) (*kgo.Record, error) {
	v, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Key: []byte(strconv.FormatInt(m.ProductID, 10)), Value: v,
		Headers: []kgo.RecordHeader{{Key: "event_id", Value: []byte(strconv.FormatInt(m.EventID, 10))}, {Key: "type", Value: []byte(m.Type)},
			{Key: "occurred_at", Value: []byte(m.OccurredAt.UTC().Format(time.RFC3339Nano))}}}, nil
}

func (p *KafkaPublisher) Close() { p.cl.Close() }

// KafkaSource — Source поверх consumer group franz-go: автокоммит выключен, ребалансировка блокируется
// на время обработки порции (offset коммитится до того, как партиция уйдёт другому участнику).
type KafkaSource struct {
	cl      *kgo.Client
	maxPoll int
}

func NewKafkaSource(c KafkaConfig, maxPoll int) (*KafkaSource, error) {
	if c.Topic == "" || c.Group == "" {
		return nil, errors.New("kafka: topic и group обязательны")
	}
	if maxPoll <= 0 {
		maxPoll = 500
	}
	opts := append(c.base(), kgo.ConsumerGroup(c.Group), kgo.ConsumeTopics(c.Topic), kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(500*time.Millisecond))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &KafkaSource{cl: cl, maxPoll: maxPoll}, nil
}

func (s *KafkaSource) Poll(ctx context.Context) ([]Record, error) {
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	fs := s.cl.PollRecords(pctx, s.maxPoll)
	var ferr error
	fs.EachError(func(t string, p int32, err error) {
		if ferr == nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			ferr = fmt.Errorf("fetch %s/%d: %w", t, p, err)
		}
	})
	var out []Record
	fs.EachRecord(func(r *kgo.Record) {
		out = append(out, Record{Value: r.Value, Partition: r.Partition, Offset: r.Offset, Raw: r})
	})
	if len(out) > 0 {
		return out, nil // записи обработаем; ошибки других партиций повторятся на следующем Poll
	}
	return nil, ferr
}

func (s *KafkaSource) Commit(ctx context.Context, recs []Record) error {
	krs := make([]*kgo.Record, 0, len(recs))
	for _, r := range recs {
		krs = append(krs, r.Raw.(*kgo.Record))
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return s.cl.CommitRecords(cctx, krs...)
}

func (s *KafkaSource) Done() { s.cl.AllowRebalance() }

func (s *KafkaSource) Close() { s.cl.Close() }

// LagSample — снимок отставания группы по топику.
type LagSample struct {
	End       int64 // сумма конечных offset партиций
	Committed int64 // сумма закоммиченных offset группы (партиции без коммита — 0)
	Lag       int64 // сумма max(end - committed, 0)
	Parts     int
}

// Lagger измеряет lag consumer group (ListEndOffsets + FetchOffsets).
type Lagger struct {
	adm        *kadm.Client
	cl         *kgo.Client
	topic, grp string
}

func NewLagger(c KafkaConfig) (*Lagger, error) {
	cl, err := kgo.NewClient(c.base()...)
	if err != nil {
		return nil, err
	}
	return &Lagger{adm: kadm.NewClient(cl), cl: cl, topic: c.Topic, grp: c.Group}, nil
}

func (l *Lagger) Sample(ctx context.Context) (LagSample, error) {
	ends, err := l.adm.ListEndOffsets(ctx, l.topic)
	if err != nil {
		return LagSample{}, err
	}
	if err := ends.Error(); err != nil {
		return LagSample{}, err
	}
	resp, err := l.adm.FetchOffsets(ctx, l.grp)
	if err != nil {
		return LagSample{}, err
	}
	if err := resp.Error(); err != nil {
		return LagSample{}, err
	}
	var s LagSample
	ends.Each(func(o kadm.ListedOffset) {
		s.Parts++
		s.End += o.Offset
		c := int64(0)
		if r, ok := resp.Lookup(l.topic, o.Partition); ok && r.At >= 0 {
			c = r.At
		}
		s.Committed += c
		if d := o.Offset - c; d > 0 {
			s.Lag += d
		}
	})
	if s.Parts == 0 {
		return s, fmt.Errorf("топик %s не найден", l.topic)
	}
	return s, nil
}

func (l *Lagger) Close() { l.cl.Close() }

// EnsureTopic создаёт топик, если его нет (идемпотентно).
func EnsureTopic(ctx context.Context, c KafkaConfig, partitions int32) (created bool, err error) {
	cl, err := kgo.NewClient(c.base()...)
	if err != nil {
		return false, err
	}
	defer cl.Close()
	_, err = kadm.NewClient(cl).CreateTopic(ctx, partitions, 1, nil, c.Topic)
	if errors.Is(err, kerr.TopicAlreadyExists) {
		return false, nil
	}
	return err == nil, err
}
