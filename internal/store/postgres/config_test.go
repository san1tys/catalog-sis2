package postgres

import (
	"strings"
	"testing"
)

const (
	testPrimaryDSN = "postgres://u1:SECRET1@db1.example:5433/cat?sslmode=disable"
	testReplicaDSN = "postgres://u2:SECRET2@db2.example:5434/cat2?sslmode=disable"
)

func TestDescribeHidesPasswords(t *testing.T) {
	d := Config{DSN: testPrimaryDSN, ReplicaDSN: testReplicaDSN, Pool: true}.Describe()
	for _, bad := range []string{"SECRET1", "SECRET2"} {
		if strings.Contains(d, bad) {
			t.Fatalf("Describe leaks password: %s", d)
		}
	}
	for _, want := range []string{"u1@db1.example:5433/cat", "replica=u2@db2.example:5434/cat2"} {
		if !strings.Contains(d, want) {
			t.Fatalf("Describe %q lacks %q", d, want)
		}
	}
}

func TestBadReplicaDSNDoesNotLeak(t *testing.T) {
	_, err := New(Config{DSN: testPrimaryDSN, ReplicaDSN: "postgres://u:SECRET3@h:notaport/db"})
	if err == nil {
		t.Fatal("want error")
	}
	if strings.Contains(err.Error(), "SECRET3") {
		t.Fatalf("error leaks password: %v", err)
	}
	if d := (Config{DSN: testPrimaryDSN, ReplicaDSN: "postgres://u:SECRET3@h:notaport/db"}).Describe(); strings.Contains(d, "SECRET3") {
		t.Fatalf("Describe leaks: %s", d)
	}
}

func TestFromEnvReplica(t *testing.T) {
	t.Setenv(EnvDSN, testPrimaryDSN)
	t.Setenv(EnvReplicaDSN, testReplicaDSN)
	c := Config{}.FromEnv()
	if c.DSN != testPrimaryDSN || c.ReplicaDSN != testReplicaDSN {
		t.Fatalf("env not applied: %+v", c)
	}
	c = Config{ReplicaDSN: "postgres://x@y/z"}.FromEnv()
	if c.ReplicaDSN != "postgres://x@y/z" {
		t.Fatal("explicit ReplicaDSN must win")
	}
}

func TestNodesAndAppNames(t *testing.T) {
	s, err := New(Config{DSN: testPrimaryDSN, ReplicaDSN: testReplicaDSN, Pool: true, MaxConns: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.replica == nil || s.primary.pool == nil || s.replica.pool == nil || s.replica.pool.Config().MaxConns != 3 {
		t.Fatal("replica node/pool not configured like primary")
	}
	if s.primary.cfg.RuntimeParams["application_name"] != "catalog-sis3" || s.replica.cfg.RuntimeParams["application_name"] != "catalog-sis3-replica" {
		t.Fatal("bad application_name")
	}
	t.Setenv(EnvReplicaDSN, "")
	s2, _ := New(Config{DSN: testPrimaryDSN})
	if s2.replica != nil {
		t.Fatal("no replica expected")
	}
}
