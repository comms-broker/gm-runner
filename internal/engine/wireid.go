package engine

import (
	"crypto/sha256"
	"math/big"
	"strings"
)

const (
	wireIDPrefix = "tmp_"
	wireIDDigits = 12
	wireIDDomain = "commsbroker/send-id/v1"
)

func WireID(sendID string) string {
	sum := sha256.Sum256([]byte(wireIDDomain + "\x00" + sendID))
	digits := new(big.Int).SetBytes(sum[:]).String()
	if len(digits) < wireIDDigits {
		digits = strings.Repeat("0", wireIDDigits-len(digits)) + digits
	}
	return wireIDPrefix + digits[:wireIDDigits]
}

func ValidWireID(id string) bool {
	digits, ok := strings.CutPrefix(id, wireIDPrefix)
	if !ok || len(digits) != wireIDDigits {
		return false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return false
		}
	}
	return true
}
