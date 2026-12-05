package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
)

const safeChars = "ACDEFGHJKLMNPQRTUVWXYZ234679"

type OutEvent struct {
	Event   string `json:"event"`
	Room    string `json:"room,omitempty"`
	Channel string `json:"channel,omitempty"`
	Data    string `json:"data,omitempty"`
	Error   string `json:"error,omitempty"`
}

type InCmd struct {
	Cmd     string `json:"cmd"`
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

func runSession(signalingURL string, stdinCh <-chan InCmd) {
	config := webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{URLs: []string{"stun:stun.l.google.com:19302"}},
		},
	}

	pc, err := webrtc.NewPeerConnection(config)
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}
	defer pc.Close()

	// 1. 초저지연 채널 (UDP 모드: 순서 보장 X, 재전송 0)
	orderedFalse := false
	maxRetransmits := uint16(0)
	fastDC, err := pc.CreateDataChannel("fast", &webrtc.DataChannelInit{
		Ordered:        &orderedFalse,
		MaxRetransmits: &maxRetransmits,
	})
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}

	// 2. 신뢰성 채널 (TCP 모드: 상태 동기화용)
	reliableDC, err := pc.CreateDataChannel("reliable", nil)
	if err != nil {
		emit(OutEvent{Event: "error", Error: err.Error()})
		return
	}

	bindChannel := func(name string, dc *webrtc.DataChannel) {
		dc.OnOpen(func() {
			if name == "fast" {
				emit(OutEvent{Event: "connected"})
			}
		})
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			emit(OutEvent{Event: "message", Channel: name, Data: string(msg.Data)})
		})
	}
	bindChannel("fast", fastDC)
	bindChannel("reliable", reliableDC)

	disconnected := make(chan struct{})
	var once sync.Once
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		if state == webrtc.PeerConnectionStateDisconnected ||
			state == webrtc.PeerConnectionStateFailed ||
			state == webrtc.PeerConnectionStateClosed {
			once.Do(func() { close(disconnected) })
		}
	})

	// Vanilla ICE 수집 완료 대기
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

	// 시그널링 서버에 2글자 방 코드 등록
	client := &http.Client{Timeout: 5 * time.Second}
	var roomCode string
	for {
		candidate := generateRoomCode()
		body, _ := json.Marshal(map[string]any{
			"roomId": candidate,
			"sdp":    pc.LocalDescription(),
		})
		resp, err := client.Post(signalingURL+"/offer", "application/json", bytes.NewReader(body))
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
		if resp.StatusCode == http.StatusConflict {
			continue
		}
		time.Sleep(1 * time.Second)
	}

	emit(OutEvent{Event: "ready", Room: roomCode})

	// Answer 폴링 (최대 60초)
	answered := false
	for i := 0; i < 60; i++ {
		select {
		case <-disconnected:
			return
		case <-time.After(1 * time.Second):
		}

		resp, err := client.Get(fmt.Sprintf("%s/answer?room=%s", signalingURL, roomCode))
		if err != nil {
			continue
		}
		if resp.StatusCode == http.StatusOK {
			var res struct {
				SDP webrtc.SessionDescription `json:"sdp"`
			}
			json.NewDecoder(resp.Body).Decode(&res)
			resp.Body.Close()
			if err := pc.SetRemoteDescription(res.SDP); err == nil {
				answered = true
				break
			}
		} else {
			resp.Body.Close()
		}
	}

	if !answered {
		return // 타임아웃 시 세션 종료 후 새 방 코드로 재시작
	}

	// 연결 유지 및 stdin 송신 루프
	for {
		select {
		case <-disconnected:
			emit(OutEvent{Event: "disconnected"})
			return
		case cmd, ok := <-stdinCh:
			if !ok {
				return
			}
			if cmd.Cmd == "send" {
				if cmd.Channel == "reliable" && reliableDC.ReadyState() == webrtc.DataChannelStateOpen {
					_ = reliableDC.SendText(cmd.Data)
				} else if fastDC.ReadyState() == webrtc.DataChannelStateOpen {
					_ = fastDC.SendText(cmd.Data)
				}
			}
		}
	}
}

func main() {
	signalingURL := flag.String("url", "", "Signaling server base URL")
	autoReconnect := flag.Bool("reconnect", true, "Auto recreate room on disconnect")
	flag.Parse()

	if *signalingURL == "" {
		fmt.Fprintln(os.Stderr, "--url is required")
		os.Exit(1)
	}

	stdinCh := make(chan InCmd, 64)
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			var cmd InCmd
			if err := json.Unmarshal(scanner.Bytes(), &cmd); err == nil {
				stdinCh <- cmd
			}
		}
		close(stdinCh)
	}()

	for {
		runSession(*signalingURL, stdinCh)
		if !*autoReconnect {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
}