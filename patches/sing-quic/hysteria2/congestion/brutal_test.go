package congestion

import (
	"testing"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
)

type fakeRTTStats struct {
	smoothed time.Duration
	latest   time.Duration
	min      time.Duration
	mdev     time.Duration
}

func (f *fakeRTTStats) MinRTT() time.Duration                  { return f.min }
func (f *fakeRTTStats) LatestRTT() time.Duration               { return f.latest }
func (f *fakeRTTStats) SmoothedRTT() time.Duration             { return f.smoothed }
func (f *fakeRTTStats) MeanDeviation() time.Duration           { return f.mdev }
func (f *fakeRTTStats) MaxAckDelay() time.Duration             { return 25 * time.Millisecond }
func (f *fakeRTTStats) PTO(bool) time.Duration                 { return 200 * time.Millisecond }
func (f *fakeRTTStats) UpdateRTT(time.Duration, time.Duration) {}
func (f *fakeRTTStats) SetMaxAckDelay(time.Duration)           {}
func (f *fakeRTTStats) SetInitialRTT(time.Duration)            {}
func (f *fakeRTTStats) OnConnectionMigration()                 {}
func (f *fakeRTTStats) ExpireSmoothedMetrics()                 {}

func TestBrutalAntiAvalancheAndRTO(t *testing.T) {
	rtt := &fakeRTTStats{
		min:      40 * time.Millisecond,
		latest:   40 * time.Millisecond,
		smoothed: 40 * time.Millisecond,
		mdev:     2 * time.Millisecond,
	}
	bs := NewBrutalSender(10_000_000, false, nil)
	bs.SetRTTStatsProvider(rtt)

	now := monotime.Now()
	var acks []congestion.AckedPacketInfo
	var losses []congestion.LostPacketInfo
	for i := 0; i < 90; i++ {
		acks = append(acks, congestion.AckedPacketInfo{PacketNumber: congestion.PacketNumber(i), BytesAcked: 1200})
	}
	for i := 90; i < 100; i++ {
		losses = append(losses, congestion.LostPacketInfo{PacketNumber: congestion.PacketNumber(i), BytesLost: 1200})
	}
	bs.OnPacketSent(now, 0, 100, 1200, true)
	bs.OnCongestionEventEx(120000, now.Add(40*time.Millisecond), acks, losses)
	if pr := bs.pacingRate(); pr <= 10_000_000 {
		t.Fatalf("expected random-loss compensation >10MB/s, got %d", pr)
	}

	rtt.latest = 200 * time.Millisecond
	rtt.smoothed = 200 * time.Millisecond
	for r := 1; r <= 5; r++ {
		pn := congestion.PacketNumber(100 + r*100)
		bs.OnPacketSent(now.Add(time.Duration(r)*50*time.Millisecond), 0, pn, 1200, true)
		bs.OnCongestionEventEx(120000, now.Add(time.Duration(r)*50*time.Millisecond),
			[]congestion.AckedPacketInfo{{PacketNumber: pn - 1, BytesAcked: 1200}},
			losses[:5])
	}
	if bs.queuedRounds < queueCapRounds {
		t.Fatalf("expected queuedRounds >= %d, got %d", queueCapRounds, bs.queuedRounds)
	}
	if bs.pacingRate() > 10_000_000 {
		t.Fatalf("expected anti-avalanche suppression <=10MB/s when queued, got %d", bs.pacingRate())
	}
	maxExpectedCwnd := congestion.ByteCount(float64(bs.pacingRate()) * 0.08 * 2 * 1.05)
	if cwnd := bs.GetCongestionWindow(); cwnd > maxExpectedCwnd {
		t.Fatalf("cwnd %d exceeded 2*minRTT clamp bound %d", cwnd, maxExpectedCwnd)
	}

	bs.OnRetransmissionTimeout(true)
	if bs.ackRate != 1.0 || bs.lossLost != 0 || bs.queuedRounds != 0 || bs.drainRounds != 0 || bs.bwEst != 0 || bs.roundMinRTT != 0 {
		t.Fatalf("expected RTO to reset loss/queue/bw state, got ackRate=%f lossLost=%f queued=%d drain=%d bwEst=%f roundMinRTT=%v",
			bs.ackRate, bs.lossLost, bs.queuedRounds, bs.drainRounds, bs.bwEst, bs.roundMinRTT)
	}
}

func TestBrutalAppLimitedDoesNotCollapseBWEst(t *testing.T) {
	rtt := &fakeRTTStats{
		min:      40 * time.Millisecond,
		latest:   40 * time.Millisecond,
		smoothed: 40 * time.Millisecond,
		mdev:     2 * time.Millisecond,
	}
	bs := NewBrutalSender(10_000_000, false, nil)
	bs.SetRTTStatsProvider(rtt)
	now := monotime.Now()

	// Seed a round boundary.
	bs.OnPacketSent(now, 0, 1, 1200, true)
	bs.OnCongestionEventEx(1200, now.Add(40*time.Millisecond),
		[]congestion.AckedPacketInfo{{PacketNumber: 1, BytesAcked: 1200}}, nil)

	// Send tiny app-limited trickle across several rounds.
	tCur := now.Add(40 * time.Millisecond)
	for r := 1; r <= 5; r++ {
		pn := congestion.PacketNumber(10 + r)
		bs.OnPacketSent(tCur, 0, pn, 1200, true)
		tCur = tCur.Add(50 * time.Millisecond)
		bs.OnCongestionEventEx(1200, tCur,
			[]congestion.AckedPacketInfo{{PacketNumber: pn, BytesAcked: 1200}}, nil)
	}
	if bs.bwEst != 0 {
		t.Fatalf("expected app-limited trickle not to seed bwEst, got %f", bs.bwEst)
	}

	// Competing flow temporarily spikes RTT; pacing rate must not collapse to trickle rate.
	rtt.latest = 200 * time.Millisecond
	rtt.smoothed = 200 * time.Millisecond
	for r := 1; r <= 5; r++ {
		pn := congestion.PacketNumber(50 + r)
		bs.OnPacketSent(tCur, 0, pn, 1200, true)
		tCur = tCur.Add(50 * time.Millisecond)
		bs.OnCongestionEventEx(1200, tCur,
			[]congestion.AckedPacketInfo{{PacketNumber: pn, BytesAcked: 1200}}, nil)
	}
	if pr := bs.pacingRate(); pr < 10_000_000 {
		t.Fatalf("app-limited trickle collapsed pacingRate to %d", pr)
	}
}
