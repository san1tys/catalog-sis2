package postgres

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// Индексы миграции и bench/sis3/s1-indexes.sql (S1-замеры) не должны расходиться.
func TestIndexesMatchBenchScript(t *testing.T) {
	re := regexp.MustCompile(`(?m)^CREATE INDEX (?:IF NOT EXISTS )?(.+);$`)
	norm := func(sql string) []string {
		var out []string
		for _, m := range re.FindAllStringSubmatch(sql, -1) {
			out = append(out, strings.Join(strings.Fields(m[1]), " "))
		}
		return out
	}
	bench, err := os.ReadFile("../../../bench/sis3/s1-indexes.sql")
	if err != nil {
		t.Fatal(err)
	}
	a, b := norm(indexesSQL), norm(string(bench))
	if len(a) != 2 || strings.Join(a, "\n") != strings.Join(b, "\n") {
		t.Fatalf("индексы расходятся:\nмиграция: %q\nbench:    %q", a, b)
	}
	if !strings.Contains(indexesSQL, "IF NOT EXISTS") {
		t.Fatal("миграция индексов должна быть идемпотентной")
	}
}
