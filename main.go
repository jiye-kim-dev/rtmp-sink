// loadtest-sink : forwarder 가 보내는 RTMP 를 받아서 버리기만 하는 더미 서버 (부하 테스트에서 Wowza 자리를 대신함)
// 인증 / 채널 검증 / 중복 스트림 검사 없이 publish 를 전부 받음. play 는 거부
//
// 실행 : go run ./cmd/loadtest-sink -addr :19351
// forwarder 쪽 : WOWZA_HOST=<sink 주소>:19351
package main

import (
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/q191201771/lal/pkg/base"
	"github.com/q191201771/lal/pkg/rtmp"
	"github.com/q191201771/naza/pkg/nazalog"
)

var errPlayNotSupported = errors.New("play not supported")

// sink : rtmp.IServerObserver 구현. 세션 수와 수신량만 셈
type sink struct {
	active   atomic.Int64 // 현재 publish 중인 세션 수
	peak     atomic.Int64 // active 의 최댓값
	accepted atomic.Int64 // 누적 publish 시작
	closed   atomic.Int64 // 누적 publish 종료
	bytes    atomic.Int64 // 누적 수신 payload 바이트 (전 세션 합)
	msgs     atomic.Int64 // 누적 수신 메시지 수 (전 세션 합)
}

func (v *sink) OnRtmpConnect(*rtmp.ServerSession, rtmp.ObjectPairArray) {}

func (v *sink) OnNewRtmpPubSession(session *rtmp.ServerSession) error {
	session.SetPubSessionObserver(v)
	v.accepted.Add(1)
	active := v.active.Add(1)
	for {
		peak := v.peak.Load()
		if active <= peak || v.peak.CompareAndSwap(peak, active) {
			break
		}
	}
	slog.Info("pub start", "app", session.AppName(), "stream", session.StreamName(), "active", active)
	return nil
}

func (v *sink) OnDelRtmpPubSession(session *rtmp.ServerSession) {
	v.closed.Add(1)
	active := v.active.Add(-1)
	stat := session.GetStat()
	slog.Info("pub stop", "app", session.AppName(), "stream", session.StreamName(), "active", active, "read_bytes", stat.ReadBytesSum)
}

func (v *sink) OnNewRtmpSubSession(*rtmp.ServerSession) error { return errPlayNotSupported }

func (v *sink) OnDelRtmpSubSession(*rtmp.ServerSession) {}

// OnReadRtmpAvMsg : 받은 데이터는 세기만 하고 버림 (Payload 는 lal 이 재사용하므로 보관하면 안 됨)
func (v *sink) OnReadRtmpAvMsg(msg base.RtmpMsg) {
	v.bytes.Add(int64(len(msg.Payload)))
	v.msgs.Add(1)
}

// reportStats : interval 마다 세션 수와 그 구간의 수신 속도를 출력. done 이 닫히면 종료
func (v *sink) reportStats(interval time.Duration, done <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var prevBytes, prevMsgs int64
	prevAt := time.Now()
	for {
		select {
		case <-done:
			return
		case now := <-ticker.C:
			bytes, msgs := v.bytes.Load(), v.msgs.Load()
			sec := now.Sub(prevAt).Seconds()
			active := v.active.Load()
			mbps := float64(bytes-prevBytes) * 8 / 1e6 / sec
			perSession := 0.0
			if active > 0 {
				perSession = mbps / float64(active)
			}
			slog.Info("stats",
				"active", active,
				"peak", v.peak.Load(),
				"accepted", v.accepted.Load(),
				"closed", v.closed.Load(),
				"mbps", round2(mbps),
				"mbps_per_session", round2(perSession),
				"msgs_per_sec", int64(float64(msgs-prevMsgs)/sec),
			)
			prevBytes, prevMsgs, prevAt = bytes, msgs, now
		}
	}
}

func round2(f float64) float64 {
	return float64(int64(f*100+0.5)) / 100
}

func main() {
	addr := flag.String("addr", ":19351", "RTMP listen 주소")
	interval := flag.Duration("interval", 5*time.Second, "stats 출력 주기")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))
	// lal 은 연결마다 info 로그를 여러 줄 남김 : 세션이 수백 개면 로그 출력이 부하가 되므로 warn 이상만
	if err := nazalog.Init(func(option *nazalog.Option) { option.Level = nazalog.LevelWarn }); err != nil {
		slog.Error("lal log init fail", "err", err)
		os.Exit(1)
	}

	v := &sink{}
	server := rtmp.NewServer(*addr, v)
	if err := server.Listen(); err != nil {
		slog.Error("listen fail", "addr", *addr, "err", err)
		os.Exit(1)
	}
	slog.Info("loadtest-sink started", "addr", *addr, "stats_interval", interval.String())

	// 고루틴 수명 : reportStats 는 done 이 닫히면, 시그널 고루틴은 시그널을 받아 listener 를 닫으면 종료
	done := make(chan struct{})
	go v.reportStats(*interval, done)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-quit
		server.Dispose() // listener 를 닫아 RunLoop 를 끝냄
	}()

	err := server.RunLoop() // listener 가 닫힐 때까지 블로킹
	close(done)
	slog.Info("loadtest-sink stopped",
		"reason", err,
		"peak", v.peak.Load(),
		"accepted", v.accepted.Load(),
		"closed", v.closed.Load(),
		"total_bytes", v.bytes.Load(),
	)
}
