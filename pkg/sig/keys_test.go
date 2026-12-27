package sig

import (
	"bytes"
	"crypto/ecdh"
	"crypto/hmac"
	"crypto/sha256"
	"testing"

	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
)

// hkdfRFC5869 is an independent HKDF-SHA256 (RFC 5869 §2.2-2.3) to check expandKeys.
func hkdfRFC5869(ikm, salt, info []byte, n int) []byte {
	ext := hmac.New(sha256.New, salt)
	ext.Write(ikm)
	prk := ext.Sum(nil)
	var okm, t []byte
	for i := byte(1); len(okm) < n; i++ {
		h := hmac.New(sha256.New, prk)
		h.Write(t)
		h.Write(info)
		h.Write([]byte{i})
		t = h.Sum(nil)
		okm = append(okm, t...)
	}
	return okm[:n]
}

func mustKey(t testing.TB) *ecdh.PrivateKey {
	t.Helper()
	k, err := newKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func ident(b byte) IdentityKey {
	var k IdentityKey
	for i := range k {
		k[i] = b + byte(i)
	}
	return k
}

func TestRFC7748Vector(t *testing.T) {
	// RFC 7748 §6.1: raw little-endian scalars and u-coordinates, as x25519-dalek's
	// StaticSecret/PublicKey bytes.
	alice, err := ecdh.X25519().NewPrivateKey(unhex(t, "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(alice.PublicKey().Bytes(), unhex(t, "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a")) {
		t.Fatal("alice's public key")
	}
	s, err := sharedSecret(alice, unhex(t, "de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f"))
	if err != nil || !bytes.Equal(s, unhex(t, "4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742")) {
		t.Fatalf("shared %x %v", s, err)
	}
}

func TestDeriveKeysBothSides(t *testing.T) {
	callerKey, calleeKey := mustKey(t), mustKey(t)
	callerID, calleeID := ident(1), ident(100)
	o1, a1, err := deriveKeys(callerKey, calleeKey.PublicKey().Bytes(), callerID, calleeID)
	if err != nil {
		t.Fatal(err)
	}
	o2, a2, err := deriveKeys(calleeKey, callerKey.PublicKey().Bytes(), callerID, calleeID)
	if err != nil {
		t.Fatal(err)
	}
	if o1 != o2 || a1 != a2 || o1 == a1 {
		t.Fatal("the two sides derive different keys")
	}

	// The split and the info string, against RFC 5869 directly.
	shared, _ := sharedSecret(callerKey, calleeKey.PublicKey().Bytes())
	info := append(append([]byte("Signal_Calling_20200807_SignallingDH_SRTPKey_KDF"), callerID[:]...), calleeID[:]...)
	okm := hkdfRFC5869(shared, make([]byte, 32), info, 88)
	if !bytes.Equal(okm[:32], o1.key[:]) || !bytes.Equal(okm[32:44], o1.salt[:]) ||
		!bytes.Equal(okm[44:76], a1.key[:]) || !bytes.Equal(okm[76:], a1.salt[:]) {
		t.Fatal("the 88 bytes are split wrong")
	}

	// Swapping the identity keys changes every part.
	o3, a3, _ := expandKeys(shared, calleeID, callerID)
	if o3.key == o1.key || o3.salt == o1.salt || a3.key == a1.key || a3.salt == a1.salt {
		t.Fatal("identity order does not matter")
	}

	// Each side sends with its own half and receives with the other's.
	ctx, crx := roleCaller.txRx(o1, a1)
	etx, erx := roleCallee.txRx(o2, a2)
	if ctx != o1 || crx != a1 || etx != a2 || erx != o2 {
		t.Fatal("txRx")
	}
}

func TestBadPeerKeys(t *testing.T) {
	own := mustKey(t)
	for _, k := range []string{
		"0000000000000000000000000000000000000000000000000000000000000000",
		"0100000000000000000000000000000000000000000000000000000000000000",
		"e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800", // order 8
		"5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157", // order 8
		"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", // p-1
		"edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", // p
		"eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", // p+1
	} {
		if _, _, err := deriveKeys(own, unhex(t, k), ident(1), ident(2)); err == nil {
			t.Errorf("low-order key %s accepted", k[:8])
		}
	}
	pub := own.PublicKey().Bytes()
	for _, b := range [][]byte{pub[:31], append(pub, 0), nil} {
		if _, _, err := deriveKeys(mustKey(t), b, ident(1), ident(2)); err == nil {
			t.Errorf("a %d-byte key accepted", len(b))
		}
	}
}

func sealRTP(t testing.TB, k srtpKey, ssrc uint32, seq uint16, payload []byte) []byte {
	t.Helper()
	ctx, err := newTxContext(k)
	if err != nil {
		t.Fatal(err)
	}
	p := rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 102, SSRC: ssrc, SequenceNumber: seq, Timestamp: 960 * uint32(seq)}, Payload: payload}
	raw, err := p.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	out, err := ctx.EncryptRTP(nil, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestSRTPDirections(t *testing.T) {
	callerKey, calleeKey := mustKey(t), mustKey(t)
	o, a, err := deriveKeys(callerKey, calleeKey.PublicKey().Bytes(), ident(1), ident(2))
	if err != nil {
		t.Fatal(err)
	}
	callerTx, _ := roleCaller.txRx(o, a)
	_, calleeRx := roleCallee.txRx(o, a)
	pkt := sealRTP(t, callerTx, 1002, 7, []byte("opus"))

	rx, err := newRxContext(calleeRx)
	if err != nil {
		t.Fatal(err)
	}
	var h rtp.Header
	plain, err := rx.DecryptRTP(nil, pkt, &h)
	if err != nil || !bytes.HasSuffix(plain, []byte("opus")) || h.SSRC != 1002 {
		t.Fatalf("%v %x", err, plain)
	}
	// A replay is rejected; the other half does not open it.
	if _, err := rx.DecryptRTP(nil, pkt, &h); err == nil {
		t.Fatal("replay accepted")
	}
	wrong, _ := srtp.CreateContext(a.key[:], a.salt[:], srtpProfile)
	if _, err := wrong.DecryptRTP(nil, pkt, &h); err == nil {
		t.Fatal("the answer key opened the caller's packet")
	}
}

// SD13 names each injected mistake on the sender's side.
func TestKeyDiagnosis(t *testing.T) {
	callerKey, calleeKey := mustKey(t), mustKey(t)
	callerID, calleeID := ident(1), ident(2)
	shared, _ := sharedSecret(calleeKey, callerKey.PublicKey().Bytes())
	d := keyDiagnosis{shared: shared, caller: callerID, callee: calleeID, role: roleCallee}

	sent := func(caller, callee IdentityKey, swapDir bool) [][]byte {
		o, a, _ := expandKeys(shared, caller, callee)
		tx, rx := roleCaller.txRx(o, a)
		if swapDir {
			tx = rx
		}
		return [][]byte{sealRTP(t, tx, 1002, 1, []byte{1}), sealRTP(t, tx, 1002, 2, []byte{2})}
	}
	for _, c := range []struct {
		name    string
		packets [][]byte
		want    string
	}{
		{"identities swapped", sent(calleeID, callerID, false), diagIdentitiesSwapped},
		{"halves swapped", sent(callerID, calleeID, true), diagHalvesSwapped},
		{"both", sent(calleeID, callerID, true), diagBothSwapped},
		{"another identity", sent(ident(9), calleeID, false), diagNone},
	} {
		if got := d.run(c.packets); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	d.clear()
	if d.shared != nil || !bytes.Equal(shared, make([]byte, 32)) {
		t.Fatal("clear")
	}
}
