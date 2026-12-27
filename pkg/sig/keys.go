package sig

import (
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"fmt"

	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"
)

// role is which side of the call a connection is.
type role uint8

const (
	roleCallee role = iota
	roleCaller
)

func (r role) String() string {
	if r == roleCaller {
		return "caller"
	}
	return "callee"
}

// srtpProfile is the only suite RingRTC negotiates for 1:1 calls; with AEAD it also
// protects SRTCP.
const srtpProfile = srtp.ProtectionProfileAeadAes256Gcm

// srtpKey is one direction's SRTP master key and salt.
type srtpKey struct {
	key  [32]byte
	salt [12]byte
}

func (k *srtpKey) clear() { *k = srtpKey{} }

// kdfInfo is the HKDF info prefix; the two identity keys follow it.
const kdfInfo = "Signal_Calling_20200807_SignallingDH_SRTPKey_KDF"

// replayWindow is the SRTP and SRTCP replay window of our receive context.
const replayWindow = 64

// newKeyPair is a connection's fresh X25519 key; its public half goes in our V4.
func newKeyPair() (*ecdh.PrivateKey, error) { return ecdh.X25519().GenerateKey(rand.Reader) }

// sharedSecret is the X25519 exchange with the peer's V4 public key: exactly 32 bytes,
// and Go rejects a low-order point itself (RingRTC's was_contributory check).
func sharedSecret(own *ecdh.PrivateKey, peerPub []byte) ([]byte, error) {
	pub, err := ecdh.X25519().NewPublicKey(peerPub)
	if err != nil {
		return nil, fmt.Errorf("sig: peer public key: %w", err)
	}
	s, err := own.ECDH(pub)
	if err != nil {
		return nil, fmt.Errorf("sig: X25519: %w", err)
	}
	return s, nil
}

// expandKeys derives the offer's and the answer's SRTP keys from the shared secret:
// HKDF-SHA256 with 32 zero bytes of salt and the info prefix followed by the caller's
// identity key, then the callee's, on both sides; 88 bytes = offer key, offer salt,
// answer key, answer salt (rr/core/connection.rs:2404-2464; the callee passes the
// sender of the offer as the caller, :770-772, the caller the receiver, :870-872).
func expandKeys(shared []byte, caller, callee IdentityKey) (offer, answer srtpKey, err error) {
	info := make([]byte, 0, len(kdfInfo)+64)
	info = append(append(append(info, kdfInfo...), caller[:]...), callee[:]...)
	okm, err := hkdf.Key(sha256.New, shared, make([]byte, 32), string(info), 88)
	if err != nil {
		return offer, answer, fmt.Errorf("sig: HKDF: %w", err)
	}
	copy(offer.key[:], okm[0:32])
	copy(offer.salt[:], okm[32:44])
	copy(answer.key[:], okm[44:76])
	copy(answer.salt[:], okm[76:88])
	clear(okm)
	return offer, answer, nil
}

// deriveKeys is the whole exchange: sharedSecret, then expandKeys.
func deriveKeys(own *ecdh.PrivateKey, peerPub []byte, caller, callee IdentityKey) (offer, answer srtpKey, err error) {
	s, err := sharedSecret(own, peerPub)
	if err != nil {
		return offer, answer, err
	}
	defer clear(s)
	return expandKeys(s, caller, callee)
}

// txRx picks our send and receive keys: the caller sends with the offer key and the
// callee with the answer key (webrtc/pc/srtp_key_carrier.cc:39-49), so each receives
// with the other's.
func (r role) txRx(offer, answer srtpKey) (tx, rx srtpKey) {
	if r == roleCaller {
		return offer, answer
	}
	return answer, offer
}

// newTxContext is the send context; one goroutine at a time (srtp/context.go:88).
func newTxContext(k srtpKey) (*srtp.Context, error) {
	return srtp.CreateContext(k.key[:], k.salt[:], srtpProfile)
}

// newRxContext is the receive context, with replay protection.
func newRxContext(k srtpKey) (*srtp.Context, error) {
	return srtp.CreateContext(k.key[:], k.salt[:], srtpProfile,
		srtp.SRTPReplayProtection(replayWindow), srtp.SRTCPReplayProtection(replayWindow))
}

// keyDiagnosis is SD13: with every inbound packet failing authentication, it tries the
// three likely mistakes of the derivation on copies of the packets and names the one
// that decrypts. It never changes the keys in use: a silent switch would hide the bug.
type keyDiagnosis struct {
	shared         []byte
	caller, callee IdentityKey
	role           role
}

// diagnosisPackets is how many failed packets are collected before diagnosing.
const diagnosisPackets = 50

// Diagnoses SD13 can name.
const (
	diagIdentitiesSwapped = "identity keys swapped"
	diagHalvesSwapped     = "offer and answer keys swapped"
	diagBothSwapped       = "identity keys and offer/answer keys swapped"
	diagNone              = "no variant decrypts: the X25519 exchange or the identity keys themselves differ"
)

// run returns the diagnosis for packets (whole SRTP packets that failed).
func (d *keyDiagnosis) run(packets [][]byte) string {
	for _, v := range []struct {
		name    string
		swapIDs bool
		swapDir bool
	}{{diagIdentitiesSwapped, true, false}, {diagHalvesSwapped, false, true}, {diagBothSwapped, true, true}} {
		caller, callee := d.caller, d.callee
		if v.swapIDs {
			caller, callee = callee, caller
		}
		offer, answer, err := expandKeys(d.shared, caller, callee)
		if err != nil {
			return err.Error()
		}
		tx, rx := d.role.txRx(offer, answer)
		if v.swapDir {
			rx = tx
		}
		ok := decryptsAny(rx, packets)
		offer.clear()
		answer.clear()
		if ok {
			return v.name
		}
	}
	return diagNone
}

func (d *keyDiagnosis) clear() {
	clear(d.shared)
	*d = keyDiagnosis{}
}

func decryptsAny(k srtpKey, packets [][]byte) bool {
	ctx, err := srtp.CreateContext(k.key[:], k.salt[:], srtpProfile, srtp.SRTPNoReplayProtection())
	if err != nil {
		return false
	}
	var h rtp.Header
	for _, p := range packets {
		if _, err := ctx.DecryptRTP(nil, p, &h); err == nil {
			return true
		}
	}
	return false
}
