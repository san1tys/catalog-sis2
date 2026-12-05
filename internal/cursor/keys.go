package cursor

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// MinKeyLen — минимальная длина ключа подписи курсоров в байтах (HMAC-SHA256).
const MinKeyLen = 32

// ParseKeys разбирает ключи подписи курсоров из текста (переменной окружения
// или файла Kubernetes Secret). Ключи записываются в base64 (стандартный или
// URL-safe алфавит, с паддингом или без) и разделяются запятыми, пробелами или
// переводами строк. Первый ключ подписывает новые курсоры, остальные только
// проверяются — это позволяет ротацию: «новый,старый».
//
// Ошибки не содержат значение ключа, только его номер.
func ParseKeys(text string) ([][]byte, error) {
	fields := strings.FieldsFunc(text, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r'
	})
	if len(fields) == 0 {
		return nil, errors.New("cursor key: пустое значение")
	}
	keys := make([][]byte, 0, len(fields))
	for i, f := range fields {
		k, err := decodeBase64(f)
		if err != nil {
			return nil, fmt.Errorf("cursor key #%d: не base64 (ожидается, например, вывод `openssl rand -base64 32`)", i+1)
		}
		if len(k) < MinKeyLen {
			return nil, fmt.Errorf("cursor key #%d: %d байт после декодирования, нужно не меньше %d", i+1, len(k), MinKeyLen)
		}
		keys = append(keys, k)
	}
	return keys, nil
}

func decodeBase64(s string) ([]byte, error) {
	for _, e := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := e.DecodeString(s); err == nil {
			return b, nil
		}
	}
	return nil, errors.New("bad base64")
}
