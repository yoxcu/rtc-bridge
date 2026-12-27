package sig

import (
	"fmt"
	"slices"
	"strings"

	"github.com/pion/ice/v4"
	"github.com/pion/stun/v3"
)

// newAgent builds a connection's ICE agent (SD14). Host candidates are UDP only, as
// RingRTC disables host TCP for 1:1 calls; relays may be reached over UDP, TCP or TLS.
// pion's 5 s disconnected plus 25 s failed timeouts are libwebrtc's 30 s ice_inactive,
// and they bound the checking phase too (ice/agent.go:685-700).
func newAgent(cc connConfig, sends *sendErrors) (*ice.Agent, error) {
	urls, err := iceURLs(cc.servers)
	if err != nil {
		return nil, err
	}
	opts := []ice.AgentOption{
		ice.WithNetworkTypes([]ice.NetworkType{ice.NetworkTypeUDP4, ice.NetworkTypeUDP6}),
		ice.WithUrls(urls),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeQueryOnly),
		ice.WithDisconnectedTimeout(cc.timers.iceDisconnected),
		ice.WithFailedTimeout(cc.timers.iceFailed),
		ice.WithLoggerFactory(pionLogs{z: cc.log, caller: cc.role == roleCaller, sends: sends}),
	}
	if cc.local != nil && cc.local.key != nil {
		// A later connection of an outgoing call: the offer's credentials (SD58). Each
		// agent still has its own sockets (no UDPMux), so equal ufrags do not collide.
		opts = append(opts, ice.WithLocalCredentials(cc.local.params.Ufrag, cc.local.params.Pwd))
	}
	if cc.relay {
		opts = append(opts, ice.WithCandidateTypes([]ice.CandidateType{ice.CandidateTypeRelay}))
	}
	opts = append(opts, cc.iceOpts...)
	return ice.NewAgentWithOptions(opts...)
}

// iceURLs turns the relay groups into pion's URIs, with each group's credentials on its
// TURN URLs. Each turn: UDP host also becomes a stun: URI for a server-reflexive
// candidate [I: Signal's TURN servers answer plain binding requests].
func iceURLs(servers []ICEServer) ([]*stun.URI, error) {
	var urls []*stun.URI
	seen := map[string]bool{}
	for _, s := range servers {
		for _, raw := range s.URLs {
			u, err := stun.ParseURI(raw)
			if err != nil {
				return nil, fmt.Errorf("sig: ICE server URL: %w", err)
			}
			if u.Scheme == stun.SchemeTypeTURN || u.Scheme == stun.SchemeTypeTURNS {
				u.Username, u.Password = s.Username, s.Credential
			}
			if !seen[u.String()] {
				seen[u.String()] = true
				urls = append(urls, u)
			}
			if u.Scheme == stun.SchemeTypeTURN && u.Proto == stun.ProtoTypeUDP {
				st := &stun.URI{Scheme: stun.SchemeTypeSTUN, Host: u.Host, Port: u.Port, Proto: stun.ProtoTypeUDP}
				if !seen[st.String()] {
					seen[st.String()] = true
					urls = append(urls, st)
				}
			}
		}
	}
	return urls, nil
}

// marshalCandidate is our candidate as RingRTC's IceCandidate: libwebrtc's line form
// has the "candidate:" prefix, which pion's Marshal leaves out.
func marshalCandidate(c ice.Candidate) []byte {
	line := "candidate:" + c.Marshal()
	return encodeICEUpdate(iceUpdate{sdp: &line})
}

// candidateKind is how logs and Info show a candidate: "relay udp4", "host udp6".
func candidateKind(c ice.Candidate) string {
	return c.Type().String() + " " + c.NetworkType().String()
}

// relayed reports whether a selected pair's kinds (evPair) go through a TURN server.
func relayed(pair [2]string) bool {
	return slices.ContainsFunc(pair[:], func(kind string) bool { return strings.HasPrefix(kind, "relay ") })
}

// mapICEState folds pion's states into what a call acts on; 0 = none of them.
func mapICEState(s ice.ConnectionState) iceState {
	switch s {
	case ice.ConnectionStateChecking:
		return iceChecking
	case ice.ConnectionStateConnected, ice.ConnectionStateCompleted:
		return iceConnected
	case ice.ConnectionStateDisconnected:
		return iceDisconnected
	case ice.ConnectionStateFailed:
		return iceFailed
	case ice.ConnectionStateClosed:
		return iceClosed
	}
	return 0
}
