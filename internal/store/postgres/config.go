package postgres

import (
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

// EnvDSN — переменная окружения с DSN (пароль не попадает в аргументы процесса).
const EnvDSN = "CATALOG_PG_DSN"

// EnvReplicaDSN — переменная окружения с DSN необязательной read replica (SIS#3, S4).
const EnvReplicaDSN = "CATALOG_PG_REPLICA_DSN"

const (
	appNamePrimary = "catalog-sis3"
	appNameReplica = "catalog-sis3-replica"
)

// Config — настройки подключения. S0: одна новая сессия на операцию Store, без пула.
type Config struct {
	DSN            string
	SearchPath     string        // необязательно: схема для изоляции тестов
	ConnectTimeout time.Duration // 0 = 5s

	// Пул (S2). По умолчанию выключен: сессия на операцию, как в S0/S1.
	Pool            bool
	MaxConns        int32         // 0 = 16
	MinConns        int32         // 0 = без прогрева
	MaxConnLifetime time.Duration // 0 = 1h
	MaxConnIdleTime time.Duration // 0 = 30m
	// SimpleProtocol отключает серверные prepared statements (нужно для PgBouncer в transaction mode).
	SimpleProtocol bool

	// Read replica (S4). Пусто = все операции идут на primary, как раньше.
	// Параметры пула, таймаут и SimpleProtocol те же, что у primary.
	ReplicaDSN        string
	ReplicaSearchPath string // только для тестов: другая схема той же БД в роли «реплики»
	// AllowReplicaNotInRecovery — для тестов: реплика не обязана быть в recovery.
	// Саму проверку pg_is_in_recovery() делает вызывающий код (cmd/server) через PingReplica.
	AllowReplicaNotInRecovery bool
}

// FromEnv подставляет DSN из окружения, если он не задан явно.
func (c Config) FromEnv() Config {
	if c.DSN == "" {
		c.DSN = os.Getenv(EnvDSN)
	}
	if c.ReplicaDSN == "" {
		c.ReplicaDSN = os.Getenv(EnvReplicaDSN)
	}
	return c
}

func (c Config) parse() (*pgx.ConnConfig, error) {
	if c.DSN == "" {
		return nil, fmt.Errorf("postgres: DSN is empty (set -pg-dsn or %s)", EnvDSN)
	}
	return c.parseNode(c.DSN, c.SearchPath, appNamePrimary)
}

// parseReplica разбирает DSN реплики с теми же параметрами, но application_name реплики.
func (c Config) parseReplica() (*pgx.ConnConfig, error) {
	return c.parseNode(c.ReplicaDSN, c.ReplicaSearchPath, appNameReplica)
}

func (c Config) parseNode(dsn, searchPath, appName string) (*pgx.ConnConfig, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: bad DSN: %s", redactErr(err))
	}
	if searchPath != "" {
		cfg.RuntimeParams["search_path"] = searchPath
	}
	if c.ConnectTimeout > 0 {
		cfg.ConnectTimeout = c.ConnectTimeout
	} else if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = 5 * time.Second
	}
	cfg.RuntimeParams["application_name"] = appName
	if c.SimpleProtocol {
		cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	}
	return cfg, nil
}

// Describe — строка для логов без секретов: user@host:port/db.
func (c Config) Describe() string {
	cfg, err := pgx.ParseConfig(c.DSN)
	if err != nil {
		return "<invalid DSN>"
	}
	out := fmt.Sprintf("%s@%s:%d/%s", cfg.User, cfg.Host, cfg.Port, cfg.Database)
	if c.Pool {
		out += fmt.Sprintf(" pool(max=%d min=%d lifetime=%s idle=%s simple=%v)", c.maxConns(), c.MinConns, c.maxLifetime(), c.maxIdle(), c.SimpleProtocol)
	}
	if c.ReplicaDSN != "" {
		if rc, err := pgx.ParseConfig(c.ReplicaDSN); err != nil {
			out += " replica=<invalid DSN>"
		} else {
			out += fmt.Sprintf(" replica=%s@%s:%d/%s", rc.User, rc.Host, rc.Port, rc.Database)
		}
	}
	return out
}

func (c Config) maxConns() int32 {
	if c.MaxConns > 0 {
		return c.MaxConns
	}
	return 16
}

func (c Config) maxLifetime() time.Duration {
	if c.MaxConnLifetime > 0 {
		return c.MaxConnLifetime
	}
	return time.Hour
}

func (c Config) maxIdle() time.Duration {
	if c.MaxConnIdleTime > 0 {
		return c.MaxConnIdleTime
	}
	return 30 * time.Minute
}

// redactErr: pgx в ошибке разбора может процитировать DSN целиком.
func redactErr(error) string { return "cannot parse DSN (details hidden to avoid leaking secrets)" }
