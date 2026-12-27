package media

/*
#cgo pkg-config: opus
#include <opus.h>
*/
import "C"

import "unsafe"

// OpusHasLBRR reports whether pkt carries SILK in-band FEC (LBRR) data. hraban's
// DecodeFEC silently falls back to PLC without it, so this is the only way to know
// whether a FEC decode recovered anything. Needs libopus >= 1.5.
func OpusHasLBRR(pkt []byte) bool {
	if len(pkt) == 0 {
		return false
	}
	return C.opus_packet_has_lbrr((*C.uchar)(unsafe.Pointer(&pkt[0])), C.opus_int32(len(pkt))) > 0
}

// opusNbSamples48 is libopus' own packet duration at 48 kHz (negative if invalid), the
// reference OpusPacketTicks48 is tested against; cgo cannot be used in _test.go files.
func opusNbSamples48(pkt []byte) int {
	if len(pkt) == 0 {
		return -1
	}
	return int(C.opus_packet_get_nb_samples((*C.uchar)(unsafe.Pointer(&pkt[0])), C.opus_int32(len(pkt)), 48000))
}
