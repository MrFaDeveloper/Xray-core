package splithttp

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// writeCoalesceParams — параметры группировки записей, задаваемые переменной
// окружения XRAY_XHTTP_WRITE_COALESCE="максБайт,максЗадержкаМС" (например
// "65536,2"). Пустая переменная или "off" отключает группировку.
type writeCoalesceParams struct {
	maxBytes int
	maxDelay time.Duration
}

func writeCoalesceFromEnv() *writeCoalesceParams {
	raw := strings.TrimSpace(os.Getenv("XRAY_XHTTP_WRITE_COALESCE"))
	if raw == "" || strings.EqualFold(raw, "off") {
		return nil
	}
	parts := strings.Split(raw, ",")
	if len(parts) != 2 {
		return nil
	}
	maxBytes, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || maxBytes <= 0 {
		return nil
	}
	delayMs, err := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err != nil || delayMs < 0 {
		return nil
	}
	return &writeCoalesceParams{maxBytes: maxBytes, maxDelay: time.Duration(delayMs) * time.Millisecond}
}
