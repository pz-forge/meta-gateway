package crypto

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

const testMasterKey = "unit-test-master-key-not-for-production"

func newTestEncrypter(t *testing.T) *Encrypter {
	t.Helper()
	enc, err := New(testMasterKey)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return enc
}

// sealLegacyV1 reproduces the old ciphertext format (SHA-256 master key, "v1:"
// prefix, RawStdEncoding) without going through the production Encrypt path, so
// the compatibility test pins the on-disk format rather than the current code.
func sealLegacyV1(t *testing.T, master string, plaintext []byte) string {
	t.Helper()
	sum := sha256.Sum256([]byte(master))
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		t.Fatalf("aes: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	nonce := make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatalf("nonce: %v", err)
	}
	return legacyVersion + ":" + base64.RawStdEncoding.EncodeToString(gcm.Seal(nonce, nonce, plaintext, nil))
}

func TestRoundTripV2(t *testing.T) {
	enc := newTestEncrypter(t)
	cases := [][]byte{
		{},
		[]byte("sk-live-abc123"),
		[]byte("多字节密钥与标点 !@#$%^&*()"),
		{0x00, 0xff, 0x01, 0x00, aes.BlockSize, 0x7f},
	}
	for _, plaintext := range cases {
		sealed, err := enc.Encrypt(plaintext)
		if err != nil {
			t.Fatalf("Encrypt(%q): %v", plaintext, err)
		}
		if !strings.HasPrefix(sealed, currentVersion+":") {
			t.Fatalf("Encrypt(%q) = %q, want %q prefix", plaintext, sealed, currentVersion+":")
		}
		got, err := enc.Decrypt(sealed)
		if err != nil {
			t.Fatalf("Decrypt(%q): %v", sealed, err)
		}
		if !bytes.Equal(got, plaintext) {
			t.Fatalf("round trip = %q, want %q", got, plaintext)
		}
	}
}

func TestEncryptUsesFreshNonceEachCall(t *testing.T) {
	enc := newTestEncrypter(t)
	plaintext := []byte("same-secret")
	seen := map[string]bool{}
	for i := 0; i < 5; i++ {
		sealed, err := enc.Encrypt(plaintext)
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		if seen[sealed] {
			t.Fatalf("Encrypt reused ciphertext %q across calls", sealed)
		}
		seen[sealed] = true
	}
}

func TestLegacyV1CiphertextStillDecrypts(t *testing.T) {
	enc := newTestEncrypter(t)
	plaintext := []byte("legacy-secret-value")
	got, err := enc.Decrypt(sealLegacyV1(t, testMasterKey, plaintext))
	if err != nil {
		t.Fatalf("Decrypt(v1): %v", err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("v1 round trip = %q, want %q", got, plaintext)
	}
	// A v1 blob encrypted under another master key must not open.
	if _, err := enc.Decrypt(sealLegacyV1(t, "another-master-key", plaintext)); err == nil {
		t.Fatal("Decrypt(v1 wrong master) succeeded, want error")
	}
}

func TestDecryptRejectsWrongKeyAndTampering(t *testing.T) {
	enc := newTestEncrypter(t)
	other, err := New("different-master-key")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	sealed, err := enc.Encrypt([]byte("integrity matters"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	if _, err := other.Decrypt(sealed); err == nil {
		t.Fatal("Decrypt with wrong key succeeded, want authentication error")
	}

	payload, err := base64.RawStdEncoding.DecodeString(strings.TrimPrefix(sealed, currentVersion+":"))
	if err != nil {
		t.Fatalf("decode sealed: %v", err)
	}
	for _, pos := range []int{0, nonceSize, len(payload) - 1} {
		tampered := append([]byte(nil), payload...)
		tampered[pos] ^= 0x01
		blob := currentVersion + ":" + base64.RawStdEncoding.EncodeToString(tampered)
		if _, err := enc.Decrypt(blob); err == nil {
			t.Fatalf("Decrypt(tampered at %d) succeeded, want error", pos)
		}
	}
}

func TestDecryptRejectsMalformedInput(t *testing.T) {
	enc := newTestEncrypter(t)
	shortNonce := base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{1}, nonceSize-1))
	cases := []struct {
		name string
		in   string
		want error
	}{
		{"no separator", "v2abc", ErrInvalidCipher},
		{"empty", "", ErrInvalidCipher},
		{"unknown version", "v9:" + shortNonce, ErrUnsupportedVers},
		{"bad base64", currentVersion + ":!!!not-base64!!!", nil},
		{"shorter than nonce", currentVersion + ":" + shortNonce, ErrInvalidCipher},
		{"nonce only", currentVersion + ":" + base64.RawStdEncoding.EncodeToString(make([]byte, nonceSize)), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := enc.Decrypt(tc.in)
			if err == nil {
				t.Fatalf("Decrypt(%q) succeeded, want error", tc.in)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("Decrypt(%q) error = %v, want %v", tc.in, err, tc.want)
			}
		})
	}
}

func TestNewRejectsEmptyMasterKey(t *testing.T) {
	if _, err := New(""); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("New(\"\") error = %v, want ErrInvalidKey", err)
	}
}

func TestEncrypterIsDeterministicAcrossInstances(t *testing.T) {
	a := newTestEncrypter(t)
	b := newTestEncrypter(t)
	if !bytes.Equal(a.KeyMaterial(), b.KeyMaterial()) {
		t.Fatal("two encrypters built from the same master key derived different keys")
	}
	if len(a.KeyMaterial()) != 32 {
		t.Fatalf("KeyMaterial length = %d, want 32", len(a.KeyMaterial()))
	}
	sealed, err := a.Encrypt([]byte("cross-process"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	got, err := b.Decrypt(sealed)
	if err != nil || string(got) != "cross-process" {
		t.Fatalf("cross-instance Decrypt = %q, %v", got, err)
	}
}

func TestExchangeFingerprintStabilityAndSeparation(t *testing.T) {
	a := newTestEncrypter(t)
	b := newTestEncrypter(t)
	base := "https://api.example.com/v1"
	key := []byte("sk-fingerprint")
	fa := a.ExchangeFingerprint(base, key)
	if fa != b.ExchangeFingerprint(base, key) {
		t.Fatal("fingerprint changed across Encrypter instances with the same master key")
	}
	if len(fa) != sha256.Size*2 {
		t.Fatalf("fingerprint length = %d, want %d hex chars", len(fa), sha256.Size*2)
	}
	if _, err := hex.DecodeString(fa); err != nil {
		t.Fatalf("fingerprint is not hex: %v", err)
	}
	if same := a.ExchangeFingerprint(base, key); same != fa {
		t.Fatal("fingerprint is not deterministic within one instance")
	}
	if fa == a.ExchangeFingerprint("https://api.example.com/v2", key) {
		t.Fatal("fingerprint ignores the base URL")
	}
	if fa == a.ExchangeFingerprint(base, []byte("sk-other")) {
		t.Fatal("fingerprint ignores the API key")
	}
	// Purpose separation: the raw API key hash must never equal the fingerprint.
	raw := sha256.Sum256(key)
	if fa == hex.EncodeToString(raw[:]) {
		t.Fatal("fingerprint equals the unsalted API key hash")
	}
}
