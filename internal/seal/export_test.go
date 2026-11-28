package seal

func SealWithNonce(s *Sealer, nonce, plaintext []byte) ([]byte, error) {
	m := *s.m
	m.nonce = func(b []byte) error {
		copy(b, nonce)
		return nil
	}
	return (&Sealer{m: &m}).Seal(plaintext)
}
