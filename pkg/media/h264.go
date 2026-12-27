package media

import "bytes"

// H.264 in Annex-B form, as WhatsApp sends it and LiveKit takes it (m6-plan §4.2): just
// enough of a parser to tell key frames, cut a stream into access units and keep the
// parameter sets in front of an IDR. One NAL scan for all of it; no meowcaller import, so
// pkg/media stays free of the WhatsApp library (V2a).

// NAL unit types (H.264 table 7-1) that the helpers below look at.
const (
	nalSlice = 1 // a non-IDR slice
	nalIDR   = 5
	nalSEI   = 6
	nalSPS   = 7
	nalPPS   = 8
	nalAUD   = 9 // access unit delimiter
)

// VideoClockRate is video's RTP clock, H.264's (RFC 6184) and VP8's (RFC 7741): VideoFrame.RTPTime counts in it.
const VideoClockRate = 90000

var startCode = []byte{0, 0, 1}

// nalUnits returns the NAL units of an Annex-B stream, without their start codes and
// trailing zero bytes (the leading 0 of a 4-byte start code is one; a NAL unit never ends
// in 0). Bytes before the first start code are not a NAL unit.
func nalUnits(data []byte) [][]byte {
	var nals [][]byte
	add := func(n []byte) {
		if n = bytes.TrimRight(n, "\x00"); len(n) > 0 {
			nals = append(nals, n)
		}
	}
	start := -1
	for i := 0; ; {
		j := bytes.Index(data[i:], startCode)
		if j < 0 {
			break
		}
		if start >= 0 {
			add(data[start : i+j])
		}
		i += j + len(startCode)
		start = i
	}
	if start >= 0 {
		add(data[start:])
	}
	return nals
}

// nalType is the type in a NAL unit's header byte.
func nalType(n []byte) byte { return n[0] & 0x1f }

// NALTypes returns the NAL unit types of an Annex-B access unit, in order.
func NALTypes(au []byte) []byte {
	var types []byte
	for _, n := range nalUnits(au) {
		types = append(types, nalType(n))
	}
	return types
}

// KeyFrame reports whether an Annex-B access unit contains an IDR slice: a decoder can
// start there (given the SPS and PPS, see ParameterSets).
func KeyFrame(au []byte) bool { return bytes.IndexByte(NALTypes(au), nalIDR) >= 0 }

// HasParameterSets reports whether an Annex-B access unit carries both an SPS and a PPS.
func HasParameterSets(au []byte) bool { return hasParameterSets(NALTypes(au)) }

func hasParameterSets(types []byte) bool {
	return bytes.IndexByte(types, nalSPS) >= 0 && bytes.IndexByte(types, nalPPS) >= 0
}

// SplitAccessUnits cuts a raw Annex-B H.264 stream (an encoder's output, ffmpeg -f h264)
// into access units, each with 4-byte start codes. A new one starts at an AUD, SEI, SPS or
// PPS, or at a slice whose first_mb_in_slice is 0, once the current one holds a slice
// (H.264 7.4.1.2.3, enough for encoder output with whole frames).
func SplitAccessUnits(data []byte) [][]byte {
	var aus [][]byte
	var cur []byte
	hasSlice := false
	for _, n := range nalUnits(data) {
		typ := nalType(n)
		slice := typ == nalSlice || typ == nalIDR
		begins := typ == nalSEI || typ == nalSPS || typ == nalPPS || typ == nalAUD ||
			(slice && len(n) > 1 && n[1]&0x80 != 0) // first_mb_in_slice ue(v) == 0 is a single 1 bit
		if begins && hasSlice {
			aus = append(aus, cur)
			cur, hasSlice = nil, false
		}
		cur = appendNAL(cur, n)
		hasSlice = hasSlice || slice
	}
	if hasSlice {
		aus = append(aus, cur)
	}
	return aus
}

// appendNAL appends n to an Annex-B buffer with a 4-byte start code.
func appendNAL(dst, n []byte) []byte {
	dst = append(dst, 0, 0, 0, 1)
	return append(dst, n...)
}

// ParameterSets keeps a stream's last SPS and PPS and puts them in front of an IDR
// access unit that comes without them. A receiver that starts at such an IDR (LiveKit's
// SFU locks a subscriber's stream only on a packet with an SPS; pion sends cached
// parameter sets only once) can decode it then. WhatsApp's periodic IDRs carry both;
// whether the ones it sends for a keyframe request do is not known yet. The zero value is
// ready; it is not safe for concurrent use (one per stream, owned by its writer).
type ParameterSets struct {
	sps, pps []byte // the last ones seen, NAL units without start codes; never aliased
}

// Repair records the SPS and PPS that au carries and returns au, or, if au is a key frame
// that lacks either, a new access unit with the last SPS and PPS seen inserted before its
// first slice (inserted true). Without both seen so far au is returned as it is. au is
// never written.
func (p *ParameterSets) Repair(au []byte) (out []byte, inserted bool) {
	nals := nalUnits(au)
	types := make([]byte, len(nals))
	for i, n := range nals {
		switch types[i] = nalType(n); types[i] {
		case nalSPS:
			p.sps = bytes.Clone(n)
		case nalPPS:
			p.pps = bytes.Clone(n)
		}
	}
	if bytes.IndexByte(types, nalIDR) < 0 || hasParameterSets(types) || p.sps == nil || p.pps == nil {
		return au, false
	}
	// The ones au has were just recorded, so inserting both never puts an older SPS or
	// PPS after a newer one; at worst au then holds an identical copy.
	out = make([]byte, 0, len(au)+len(p.sps)+len(p.pps)+8)
	for _, n := range nals {
		if typ := nalType(n); !inserted && (typ == nalSlice || typ == nalIDR) {
			out = appendNAL(appendNAL(out, p.sps), p.pps)
			inserted = true
		}
		out = appendNAL(out, n)
	}
	return out, inserted
}

// VideoSize returns the picture size that the first SPS of an Annex-B access unit
// declares, cropping applied (H.264 7.3.2.1.1, 7.4.2.1.1); ok is false without an SPS or
// for one it cannot read. The rotate stage restarts its encoder when a key frame's size
// changes (m6-plan §14.5).
func VideoSize(au []byte) (width, height int, ok bool) {
	for _, n := range nalUnits(au) {
		if nalType(n) == nalSPS {
			return spsSize(n)
		}
	}
	return 0, 0, false
}

// spsSize reads an SPS NAL unit (its header byte included) up to the cropping window.
func spsSize(n []byte) (width, height int, ok bool) {
	r := bitReader{data: unescape(n[1:])}
	profile := r.bits(8)
	r.bits(16) // constraint flags, level_idc
	r.ue()     // seq_parameter_set_id
	chroma := 1
	switch profile {
	case 100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135: // the profiles with chroma_format_idc
		if chroma = r.ue(); chroma == 3 && r.bit() == 1 { // separate_colour_plane_flag: three monochrome planes
			chroma = 0
		}
		r.ue()            // bit_depth_luma_minus8
		r.ue()            // bit_depth_chroma_minus8
		r.bit()           // qpprime_y_zero_transform_bypass_flag
		if r.bit() == 1 { // seq_scaling_matrix_present_flag
			lists := 8
			if chroma == 3 {
				lists = 12
			}
			for i := range lists {
				if r.bit() == 1 { // seq_scaling_list_present_flag: 4x4 lists first, then 8x8
					size := 16
					if i >= 6 {
						size = 64
					}
					r.scalingList(size)
				}
			}
		}
	}
	r.ue()          // log2_max_frame_num_minus4
	switch r.ue() { // pic_order_cnt_type
	case 0:
		r.ue() // log2_max_pic_order_cnt_lsb_minus4
	case 1:
		r.bit()         // delta_pic_order_always_zero_flag
		r.se()          // offset_for_non_ref_pic
		r.se()          // offset_for_top_to_bottom_field
		cycle := r.ue() // num_ref_frames_in_pic_order_cnt_cycle, at most 255
		if cycle > 255 {
			return 0, 0, false
		}
		for range cycle {
			r.se()
		}
	}
	r.ue()  // max_num_ref_frames
	r.bit() // gaps_in_frame_num_value_allowed_flag
	widthMBs, heightUnits := r.ue()+1, r.ue()+1
	frameMBsOnly := r.bit()
	if frameMBsOnly == 0 {
		r.bit() // mb_adaptive_frame_field_flag
	}
	r.bit() // direct_8x8_inference_flag
	width, height = widthMBs*16, (2-frameMBsOnly)*heightUnits*16
	if r.bit() == 1 { // frame_cropping_flag
		// Crop units (table 6-1): 4:2:0 counts chroma samples both ways, 4:2:2 across.
		cropX, cropY := 1, 2-frameMBsOnly
		switch chroma {
		case 1:
			cropX, cropY = 2, 2*cropY
		case 2:
			cropX = 2
		}
		left, right, top, bottom := r.ue(), r.ue(), r.ue(), r.ue()
		width -= cropX * (left + right)
		height -= cropY * (top + bottom)
	}
	if r.bad || width <= 0 || height <= 0 {
		return 0, 0, false
	}
	return width, height, true
}

// unescape removes the emulation prevention bytes of a NAL unit's payload (the 3 in
// every 00 00 03).
func unescape(b []byte) []byte {
	out := make([]byte, 0, len(b))
	zeros := 0
	for _, c := range b {
		if zeros >= 2 && c == 3 {
			zeros = 0
			continue
		}
		if c == 0 {
			zeros++
		} else {
			zeros = 0
		}
		out = append(out, c)
	}
	return out
}

// bitReader reads an RBSP bit by bit; past its end it reads zeros and sets bad.
type bitReader struct {
	data []byte
	pos  int // in bits
	bad  bool
}

func (r *bitReader) bit() int {
	if r.pos >= 8*len(r.data) {
		r.bad = true
		return 0
	}
	b := int(r.data[r.pos/8]>>(7-r.pos%8)) & 1
	r.pos++
	return b
}

func (r *bitReader) bits(n int) int {
	v := 0
	for range n {
		v = v<<1 | r.bit()
	}
	return v
}

// ue is an unsigned Exp-Golomb code (9.1); more than 31 leading zeros is no valid SPS.
func (r *bitReader) ue() int {
	zeros := 0
	for r.bit() == 0 {
		if zeros++; zeros > 31 || r.bad {
			r.bad = true
			return 0
		}
	}
	return 1<<zeros - 1 + r.bits(zeros)
}

// se is a signed Exp-Golomb code (9.1.1).
func (r *bitReader) se() int {
	k := r.ue()
	if k%2 == 1 {
		return (k + 1) / 2
	}
	return -k / 2
}

// scalingList skips one scaling_list() of size entries (7.3.2.1.1.1): only its length
// matters here.
func (r *bitReader) scalingList(size int) {
	last, next := 8, 8
	for range size {
		if next != 0 {
			next = (last + r.se() + 256) % 256
		}
		if next != 0 {
			last = next
		}
	}
}
