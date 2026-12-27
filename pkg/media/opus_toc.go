package media

// maxPacketTicks48 is the longest legal Opus packet, 120 ms (RFC 6716 §3.2.5).
const maxPacketTicks48 = 5760

// OpusPacketTicks48 returns the duration of an Opus packet in 48 kHz ticks (the RTP
// clock) from its TOC byte and, for code 3, the frame count byte (RFC 6716 §3.1). It
// returns 0 for an empty or invalid packet. The receive path needs this before
// decoding, to size the concealment of a gap and to tell a DTX pause from loss; it
// matches libopus' opus_packet_get_nb_samples for every TOC/count byte pair.
func OpusPacketTicks48(pkt []byte) int {
	if len(pkt) == 0 {
		return 0
	}
	cfg := pkt[0] >> 3
	var perFrame int
	switch {
	case cfg < 12: // SILK NB/MB/WB: 10, 20, 40, 60 ms
		perFrame = [4]int{480, 960, 1920, 2880}[cfg&3]
	case cfg < 16: // Hybrid SWB/FB: 10, 20 ms
		perFrame = [2]int{480, 960}[cfg&1]
	default: // CELT NB/WB/SWB/FB: 2.5, 5, 10, 20 ms
		perFrame = [4]int{120, 240, 480, 960}[cfg&3]
	}
	frames := 1
	switch pkt[0] & 3 {
	case 1, 2:
		frames = 2
	case 3:
		if len(pkt) < 2 {
			return 0
		}
		frames = int(pkt[1] & 0x3f)
	}
	if d := frames * perFrame; d <= maxPacketTicks48 {
		return d
	}
	return 0
}
