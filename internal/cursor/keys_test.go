package cursor

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
)

func TestParseKeys(t *testing.T) {
	k1 := bytes.Repeat([]byte{1}, 32)
	k2 := bytes.Repeat([]byte{2}, 48)
	std, url := base64.StdEncoding.EncodeToString(k1), base64.RawURLEncoding.EncodeToString(k2)
	for _, in := range []string{std + "," + url, std + "\n" + url + "\n", "  " + std + " ,\t" + url} {
		keys, err := ParseKeys(in)
		if err != nil || len(keys) != 2 || !bytes.Equal(keys[0], k1) || !bytes.Equal(keys[1], k2) {
			t.Fatalf("%q: keys=%d err=%v", in, len(keys), err)
		}
	}
	short := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 31))
	for _, in := range []string{"", " \n", short, std + ",not*base64", std + "," + short} {
		_, err := ParseKeys(in)
		if err == nil {
			t.Fatalf("%q: ожидалась ошибка", in)
		}
		if strings.Contains(err.Error(), short) || strings.Contains(err.Error(), std) {
			t.Fatalf("ошибка раскрывает ключ: %v", err)
		}
	}
}
