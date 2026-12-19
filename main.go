package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/mdns/v2"
	"github.com/pion/webrtc/v4"
	"golang.org/x/net/ipv4"
)

const safeChars = "ACDEFGHJKLMNPQRTUVWXYZ234679"

type OutEvent struct {
	Event   string `json:"event"`
	Room    string `json:"room,omitempty"`
	PeerID  string `json:"peer_id,omitempty"`
	Channel string `json:"channel,omitempty"`
	Data    string `json:"data,omitempty"`
	Error   string `json:"error,omitempty"`
}

type InCmd struct {
	Cmd     string `json:"cmd"`
	PeerID  string `json:"peer_id,omitempty"`
	Channel string `json:"channel,omitempty"`
	Data    string `json:"data,omitempty"`
}

var outMu sync.Mutex

func emit(ev OutEvent) {
	outMu.Lock()
	defer outMu.Unlock()

	b, _ := json.Marshal(ev)
	fmt.Println(string(b))
}

func generateRoomCode() string {
	b := make([]byte, 2)

	for i := range b {
		n, _ := rand.Int(rand.Reader, big.NewInt(int64(len(safeChars))))
		b[i] = safeChars[n.Int64()]
	}

	return string(b)
}

type Channels struct {
	mu                 sync.RWMutex
	fast               *webrtc.DataChannel
	reliable           *webrtc.DataChannel
	peerID             string
	opened             map[string]bool
	connected          bool
	fastDropped        uint64
	lastFastDropReport time.Time
}

const maxFastBufferedAmount = 16 * 1024

func (c *Channels) bind(name, peerID string, dc *webrtc.DataChannel) {
	c.mu.Lock()
	if c.opened == nil {
		c.opened = make(map[string]bool)
	}
	c.peerID = peerID

	if name == "fast" {
		c.fast = dc
	} else if name == "reliable" {
		c.reliable = dc
	}

	c.mu.Unlock()

	dc.OnOpen(func() {
		c.mu.Lock()
		c.opened[name] = true
		ready := c.opened["fast"] && c.opened["reliable"] && !c.connected
		if ready {
			c.connected = true
		}
		eventPeerID := c.peerID
		c.mu.Unlock()
		if ready {
			emit(OutEvent{Event: "connected", PeerID: eventPeerID})
		}
	})

	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		emit(OutEvent{
			Event:   "message",
			PeerID:  peerID,
			Channel: name,
			Data:    string(msg.Data),
		})
	})
}

func (c *Channels) send(cmd InCmd) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if cmd.Channel == "reliable" {
		if c.reliable == nil ||
			c.reliable.ReadyState() != webrtc.DataChannelStateOpen {
			fmt.Fprintf(os.Stderr, "[WebRTC:%s] reliable send skipped: channel not open\n", c.peerID)
			return
		}
		if err := c.reliable.SendText(cmd.Data); err != nil {
			fmt.Fprintf(os.Stderr, "[WebRTC:%s] reliable send failed: %v\n", c.peerID, err)
		}
		return
	}

	if c.fast != nil &&
		c.fast.ReadyState() == webrtc.DataChannelStateOpen {
		buffered := c.fast.BufferedAmount()
		if buffered >= maxFastBufferedAmount {
			c.fastDropped++
			if time.Since(c.lastFastDropReport) >= time.Second {
				fmt.Fprintf(
					os.Stderr,
					"[WebRTC:%s] dropped %d fast messages (buffered=%d bytes)\n",
					c.peerID,
					c.fastDropped,
					buffered,
				)
				c.fastDropped = 0
				c.lastFastDropReport = time.Now()
			}
			return
		}
		if err := c.fast.SendText(cmd.Data); err != nil {
			fmt.Fprintf(os.Stderr, "[WebRTC:%s] fast send failed: %v\n", c.peerID, err)
		}
	}
}

func resolveMDNS(ctx context.Context, host string) (string, error) {
	addr4, err := net.ResolveUDPAddr("udp4", mdns.DefaultAddressIPv4)
	if err != nil {
		return "", err
	}

	l, err := net.ListenUDP("udp4", addr4)
	if err != nil {
		return "", err
	}

	server, err := mdns.Server(ipv4.NewPacketConn(l), nil, &mdns.Config{})
	if err != nil {
		l.Close()
		return "", err
	}
	defer server.Close()

	qCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	_, ip, err := server.QueryAddr(qCtx, strings.TrimSuffix(host, "."))
	if err != nil {
		return "", err
	}

	return ip.String(), nil
}

func newHTTPClient() *http.Client {
	baseDialer := &net.Dialer{Timeout: 5 * time.Second}

	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err == nil {
				trimmed := strings.ToLower(strings.TrimSuffix(host, "."))
				if strings.HasSuffix(trimmed, ".local") {
					if ip, mdnsErr := resolveMDNS(ctx, host); mdnsErr == nil {
						return baseDialer.DialContext(ctx, network, net.JoinHostPort(ip, port))
					}
				}
			}
			return baseDialer.DialContext(ctx, network, addr)
		},
	}

	return &http.Client{
		Timeout:   5 * time.Second,
		Transport: transport,
	}
}

func parseMDNSMode(mode string) ice.MulticastDNSMode {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "gather":
		return ice.MulticastDNSModeQueryAndGather
	case "disabled":
		return ice.MulticastDNSModeDisabled
	default:
		return ice.MulticastDNSModeQueryOnly
	}
}

func newPeerConnection(
	mdnsMode string,
	portMin int,
	portMax int,
	hostIP string,
	tcpMux ice.TCPMux,
) (*webrtc.PeerConnection, error) {
	se := webrtc.SettingEngine{}
	se.SetICEMulticastDNSMode(parseMDNSMode(mdnsMode))
	se.SetICETimeouts(15*time.Second, 30*time.Second, 2*time.Second)

	if portMin > 0 && portMax >= portMin {
		if err := se.SetEphemeralUDPPortRange(uint16(portMin), uint16(portMax)); err != nil {
			return nil, fmt.Errorf("invalid UDP port range %d-%d: %w", portMin, portMax, err)
		}
	}

	if tcpMux != nil {
		se.SetICETCPMux(tcpMux)
		se.SetNetworkTypes([]webrtc.NetworkType{
			webrtc.NetworkTypeUDP4,
			webrtc.NetworkTypeTCP4,
		})
	}

	if hostIP = strings.TrimSpace(hostIP); hostIP != "" {
		if err := se.SetICEAddressRewriteRules(webrtc.ICEAddressRewriteRule{
			External:        []string{hostIP},
			AsCandidateType: webrtc.ICECandidateTypeHost,
			Mode:            webrtc.ICEAddressRewriteReplace,
		}); err != nil {
			return nil, fmt.Errorf("invalid host IP rewrite rule (%s): %w", hostIP, err)
		}
	}

	api := webrtc.NewAPI(webrtc.WithSettingEngine(se))
	return api.NewPeerConnection(webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{URLs: []string{"stun:stun.l.google.com:19302"}},
		},
	})
}

func setupConnectionEvents(pc *webrtc.PeerConnection) chan struct{} {
	disconnected := make(chan struct{})
	var once sync.Once

	pc.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		fmt.Fprintf(os.Stderr, "[rtc-bridge] ice state: %s\n", state.String())
	})

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		fmt.Fprintf(os.Stderr, "[rtc-bridge] connection state: %s\n", state.String())
		if state == webrtc.PeerConnectionStateFailed ||
			state == webrtc.PeerConnectionStateClosed {
			once.Do(func() {
				close(disconnected)
			})
		}
	})

	return disconnected
}

func runSendLoop(
	disconnected <-chan struct{},
	stdinCh <-chan InCmd,
	channels *Channels,
	peerID string,
) {
	for {
		select {
		case <-disconnected:
			emit(OutEvent{Event: "disconnected", PeerID: peerID})
			return

		case cmd, ok := <-stdinCh:
			if !ok {
				return
			}

			if cmd.Cmd == "send" {
				channels.send(cmd)
			}
		}
	}
}

// 방 생성자
func runCreateSession(
	signalingURL string,
	mdnsMode string,
	portMin int,
	portMax int,
	hostIP string,
	tcpMux ice.TCPMux,
	stdinCh <-chan InCmd,
	stdinClosed <-chan struct{},
) {
	client := newHTTPClient()
	var roomCode string

	for {
		candidate := generateRoomCode()
		body, _ := json.Marshal(map[string]any{
			"roomId": candidate,
		})

		resp, err := client.Post(
			signalingURL+"/session",
			"application/json",
			bytes.NewReader(body),
		)

		if err != nil {
			emit(OutEvent{Event: "error", Error: err.Error()})
			time.Sleep(2 * time.Second)
			continue
		}

		resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			roomCode = candidate
			break
		}

		if resp.StatusCode != http.StatusConflict {
			emit(OutEvent{
				Event: "error",
				Error: fmt.Sprintf("offer registration failed: %s", resp.Status),
			})
			time.Sleep(time.Second)
		}
	}

	emit(OutEvent{Event: "ready", Room: roomCode})
	fmt.Fprintf(os.Stderr, "[rtc-bridge] ready room=%s\n", roomCode)

	peerMu := sync.RWMutex{}
	peerChannels := make(map[string]*Channels)
	startPeer := func(peerID string) {
		peerMu.Lock()
		if _, exists := peerChannels[peerID]; exists {
			peerMu.Unlock()
			return
		}
		channels := &Channels{}
		peerChannels[peerID] = channels
		peerMu.Unlock()

		go func() {
			defer func() {
				peerMu.Lock()
				delete(peerChannels, peerID)
				peerMu.Unlock()
			}()
			runHostPeer(
				client,
				signalingURL,
				roomCode,
				peerID,
				mdnsMode,
				portMin,
				portMax,
				hostIP,
				tcpMux,
				channels,
			)
		}()
	}

	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stdinClosed:
				return
			case <-ticker.C:
			}

			resp, err := client.Get(
				fmt.Sprintf("%s/joins?room=%s",
					signalingURL,
					url.QueryEscape(roomCode),
				),
			)
			if err != nil {
				fmt.Fprintf(os.Stderr, "[rtc-bridge] join poll failed: %v\n", err)
				continue
			}
			if resp.StatusCode != http.StatusOK {
				if resp.StatusCode != http.StatusNotFound {
					fmt.Fprintf(os.Stderr, "[rtc-bridge] join poll returned %s\n", resp.Status)
				}
				resp.Body.Close()
				continue
			}
			var pending struct {
				Peers []string `json:"peers"`
			}
			err = json.NewDecoder(resp.Body).Decode(&pending)
			resp.Body.Close()
			if err != nil {
				fmt.Fprintf(os.Stderr, "[rtc-bridge] invalid join response: %v\n", err)
				continue
			}
			for _, peerID := range pending.Peers {
				if peerID != "" {
					startPeer(peerID)
				}
			}
		}
	}()

	for {
		select {
		case <-stdinClosed:
			return
		case cmd, ok := <-stdinCh:
			if !ok {
				return
			}
			if cmd.Cmd != "send" {
				continue
			}
			peerMu.RLock()
			if cmd.PeerID != "" {
				if channels := peerChannels[cmd.PeerID]; channels != nil {
					channels.send(cmd)
				} else {
					fmt.Fprintf(os.Stderr, "[rtc-bridge] send target peer unavailable: %s\n", cmd.PeerID)
				}
			} else {
				for _, channels := range peerChannels {
					channels.send(cmd)
				}
			}
			peerMu.RUnlock()
		}
	}
}

func runHostPeer(
	client *http.Client,
	signalingURL string,
	roomCode string,
	peerID string,
	mdnsMode string,
	portMin int,
	portMax int,
	hostIP string,
	tcpMux ice.TCPMux,
	channels *Channels,
) {
	pc, err := newPeerConnection(mdnsMode, portMin, portMax, hostIP, tcpMux)
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}
	defer pc.Close()

	if err := createPeerChannels(pc, channels, peerID); err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}
	disconnected := setupConnectionEvents(pc)

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}
	gatherComplete := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}
	<-gatherComplete

	body, _ := json.Marshal(map[string]any{
		"roomId": roomCode,
		"peerId": peerID,
		"sdp":    pc.LocalDescription(),
	})
	resp, err := client.Post(
		signalingURL+"/peer/offer",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		emit(OutEvent{Event: "error", Error: fmt.Sprintf("offer registration failed: %s", resp.Status)})
		return
	}

	for i := 0; i < 60; i++ {
		select {
		case <-disconnected:
			return
		case <-time.After(time.Second):
		}
		resp, err = client.Get(fmt.Sprintf(
			"%s/peer/answer?room=%s&peerId=%s",
			signalingURL,
			url.QueryEscape(roomCode),
			url.QueryEscape(peerID),
		))
		if err != nil {
			fmt.Fprintf(os.Stderr, "[rtc-bridge] answer poll failed for peer %s: %v\n", peerID, err)
			continue
		}
		if resp.StatusCode == http.StatusOK {
			var answer struct {
				SDP webrtc.SessionDescription `json:"sdp"`
			}
			err = json.NewDecoder(resp.Body).Decode(&answer)
			resp.Body.Close()
			if err == nil && answer.SDP.SDP != "" {
				if err = pc.SetRemoteDescription(answer.SDP); err == nil {
					fmt.Fprintf(os.Stderr, "[rtc-bridge] peer %s connected to room=%s\n", peerID, roomCode)
					<-disconnected
					emit(OutEvent{Event: "disconnected", PeerID: peerID})
					return
				}
			}
		} else {
			if resp.StatusCode != http.StatusNoContent {
				fmt.Fprintf(os.Stderr, "[rtc-bridge] answer poll for peer %s returned %s\n", peerID, resp.Status)
			}
			resp.Body.Close()
		}
	}
	emit(OutEvent{Event: "error", Error: fmt.Sprintf("timed out waiting for peer %s answer", peerID)})
}

func createPeerChannels(pc *webrtc.PeerConnection, channels *Channels, peerID string) error {
	orderedFalse := false
	maxRetransmits := uint16(0)
	fastDC, err := pc.CreateDataChannel("fast", &webrtc.DataChannelInit{
		Ordered:        &orderedFalse,
		MaxRetransmits: &maxRetransmits,
	})
	if err != nil {
		return err
	}
	reliableDC, err := pc.CreateDataChannel("reliable", nil)
	if err != nil {
		return err
	}
	channels.bind("fast", peerID, fastDC)
	channels.bind("reliable", peerID, reliableDC)
	return nil
}

// 방 참여자
func runJoinSession(
	signalingURL string,
	roomCode string,
	mdnsMode string,
	portMin int,
	portMax int,
	hostIP string,
	tcpMux ice.TCPMux,
	stdinCh <-chan InCmd,
) {
	peerID := generatePeerID()
	if peerID == "" {
		emit(OutEvent{Event: "error", Error: "could not generate peer ID"})
		return
	}

	pc, err := newPeerConnection(mdnsMode, portMin, portMax, hostIP, tcpMux)
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}
	defer pc.Close()

	channels := &Channels{}

	// 방 생성자가 만든 DataChannel을 수신한다.
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		channels.bind(dc.Label(), peerID, dc)
	})

	disconnected := setupConnectionEvents(pc)

	client := newHTTPClient()
	joinBody, _ := json.Marshal(map[string]string{
		"roomId": roomCode,
		"peerId": peerID,
	})
	joinResp, err := client.Post(
		signalingURL+"/join",
		"application/json",
		bytes.NewReader(joinBody),
	)
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}
	joinResp.Body.Close()
	if joinResp.StatusCode != http.StatusOK {
		emit(OutEvent{Event: "error", Error: fmt.Sprintf("join request failed: %s", joinResp.Status)})
		return
	}

	// Offer 가져오기
	var offer webrtc.SessionDescription
	gotOffer := false

	for i := 0; i < 60; i++ {
		select {
		case <-disconnected:
			return
		case <-time.After(time.Second):
		}

		resp, err := client.Get(
			fmt.Sprintf("%s/peer/offer?room=%s&peerId=%s",
				signalingURL,
				url.QueryEscape(roomCode),
				url.QueryEscape(peerID),
			),
		)

		if err != nil {
			continue
		}

		if resp.StatusCode == http.StatusOK {
			var res struct {
				SDP webrtc.SessionDescription `json:"sdp"`
			}

			err := json.NewDecoder(resp.Body).Decode(&res)
			resp.Body.Close()

			if err == nil && res.SDP.SDP != "" {
				offer = res.SDP
				gotOffer = true
				break
			}
		} else if resp.StatusCode != http.StatusNoContent {
			resp.Body.Close()
			emit(OutEvent{Event: "error", Error: fmt.Sprintf("offer request failed: %s", resp.Status)})
			return
		} else {
			resp.Body.Close()
		}
	}

	if !gotOffer {
		emit(OutEvent{
			Event: "error",
			Error: "timed out waiting for offer",
		})
		return
	}

	if err := pc.SetRemoteDescription(offer); err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}

	// Answer 생성
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}

	gatherComplete := webrtc.GatheringCompletePromise(pc)

	if err := pc.SetLocalDescription(answer); err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}

	<-gatherComplete

	// Answer 등록
	body, _ := json.Marshal(map[string]any{
		"roomId": roomCode,
		"peerId": peerID,
		"sdp":    pc.LocalDescription(),
	})

	resp, err := client.Post(
		signalingURL+"/peer/answer",
		"application/json",
		bytes.NewReader(body),
	)

	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}

	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		emit(OutEvent{
			Event: "error",
			Error: fmt.Sprintf("answer registration failed: %s", resp.Status),
		})
		return
	}

	runSendLoop(disconnected, stdinCh, channels, peerID)
}

func generatePeerID() string {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return ""
	}
	return hex.EncodeToString(random)
}

func listenTCPInRange(tcpPort, portMin, portMax int) (*net.TCPListener, int, error) {
	if tcpPort <= 0 {
		return nil, 0, nil
	}

	l, err := net.ListenTCP("tcp4", &net.TCPAddr{Port: tcpPort})
	if err == nil {
		return l, tcpPort, nil
	}

	if portMin > 0 && portMax >= portMin {
		for p := portMin; p <= portMax; p++ {
			if p == tcpPort {
				continue
			}
			if alt, altErr := net.ListenTCP("tcp4", &net.TCPAddr{Port: p}); altErr == nil {
				return alt, p, nil
			}
		}
	}

	return nil, 0, err
}

func main() {
	signalingURL := flag.String("url", "", "Signaling server base URL")
	roomCode := flag.String("room", "", "Join an existing room")
	autoReconnect := flag.Bool("reconnect", true, "Auto reconnect")
	mdnsMode := flag.String("mdns", "query", "mDNS mode: query, gather, or disabled")
	portMin := flag.Int("port-min", 50000, "Minimum UDP port for ICE")
	portMax := flag.Int("port-max", 50009, "Maximum UDP port for ICE")
	tcpPort := flag.Int("tcp-port", 50000, "TCP port for passive ICE-TCP (0 to disable)")
	hostIP := flag.String("host-ip", os.Getenv("HOST_IP"), "External/LAN IP to advertise instead of container IP")
	flag.Parse()

	if *signalingURL == "" {
		fmt.Fprintln(os.Stderr, "--url is required")
		os.Exit(1)
	}

	var tcpMux ice.TCPMux
	if *tcpPort > 0 {
		tcpListener, boundPort, err := listenTCPInRange(*tcpPort, *portMin, *portMax)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[rtc-bridge] ICE-TCP listen failed on :%d (range %d-%d): %v\n", *tcpPort, *portMin, *portMax, err)
		} else {
			defer tcpListener.Close()
			tcpMux = webrtc.NewICETCPMux(nil, tcpListener, 8)
			fmt.Fprintf(os.Stderr, "[rtc-bridge] ICE-TCP listening on :%d\n", boundPort)
		}
	}

	stdinCh := make(chan InCmd, 64)
	stdinClosed := make(chan struct{})

	go func() {
		scanner := bufio.NewScanner(os.Stdin)

		for scanner.Scan() {
			var cmd InCmd

			if err := json.Unmarshal(scanner.Bytes(), &cmd); err == nil {
				stdinCh <- cmd
			}
		}

		close(stdinCh)
		close(stdinClosed)
	}()

	for {
		if *roomCode == "" {
			runCreateSession(*signalingURL, *mdnsMode, *portMin, *portMax, *hostIP, tcpMux, stdinCh, stdinClosed)
		} else {
			runJoinSession(*signalingURL, *roomCode, *mdnsMode, *portMin, *portMax, *hostIP, tcpMux, stdinCh)
		}

		if !*autoReconnect {
			break
		}

		select {
		case <-stdinClosed:
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}
