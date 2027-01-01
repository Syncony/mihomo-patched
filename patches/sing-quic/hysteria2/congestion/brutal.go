package congestion

import (
	"fmt"
	"math"
	"time"

	"github.com/metacubex/quic-go/congestion"
	"github.com/metacubex/quic-go/monotime"
	"github.com/metacubex/sing/common/logger"
)

const (
	initMaxDatagramSize = congestion.InitialPacketSize

	minSampleCount             = 50.0
	minAckRate                 = 0.8
	congestionWindowMultiplier = 2
	lossTau                    = 2500 * time.Millisecond
	minRTTWindow               = 20 * time.Second
	queueSuppressRounds        = 2
	queueCapRounds             = 4
	maxQueuedRounds            = 6
	drainRefreshRounds         = 8
	minBps                     = 65536 // 64 KB/s
	debugPrintInterval         = 2
)

var _ congestion.CongestionControlEx = &BrutalSender{}

type BrutalSender struct {
	rttStats        congestion.RTTStatsProvider
	bps             congestion.ByteCount
	maxDatagramSize congestion.ByteCount
	pacer           *pacer

	ackRate float64

	// Smooth time-decayed loss counters
	lossAcked float64
	lossLost  float64
	lossAt    monotime.Time

	// Round-trip & standing-queue tracking for anti-avalanche
	lastSentPacket      congestion.PacketNumber
	currentRoundTripEnd congestion.PacketNumber
	minRTT              time.Duration
	minRTTAt            monotime.Time
	roundMinRTT         time.Duration
	standingRTT         time.Duration
	prevStandingRTT     time.Duration
	queuedRounds        int
	drainRounds         int

	// Drop-tail burst-bucket policer detector (no RTT inflation).
	burstPeakBps     float64
	burstStartAt     monotime.Time
	burstPeakAt      monotime.Time
	burstCliffStreak int
	burstCliffSum    float64
	burstCliffCnt    int
	burstCapBps      float64
	burstCapAt       monotime.Time
	burstCleanRounds int

	// Smoothed delivered bandwidth (bytes/sec)
	bwEst            float64
	roundStartAt     monotime.Time
	roundAckedBytes  uint64
	roundSentBytes   uint64
	roundMaxInFlight congestion.ByteCount

	debug                 bool
	logger                logger.Logger
	lastAckPrintTimestamp int64
}

func NewBrutalSender(bps uint64, debug bool, logger logger.Logger) *BrutalSender {
	bs := &BrutalSender{
		bps:                 congestion.ByteCount(bps),
		maxDatagramSize:     initMaxDatagramSize,
		ackRate:             1.0,
		lastSentPacket:      -1,
		currentRoundTripEnd: -1,
		debug:               debug,
		logger:              logger,
	}
	bs.pacer = newPacer(func() congestion.ByteCount {
		return bs.pacingRate()
	})
	return bs
}

func (b *BrutalSender) pacingRate() congestion.ByteCount {
	effRate := float64(b.bps)
	switch {
	case b.queuedRounds < queueSuppressRounds:
		effRate /= b.ackRate
	case b.queuedRounds >= queueCapRounds && b.bwEst > 0 && b.bwEst < effRate:
		effRate = b.bwEst * 0.875
	case b.queuedRounds == queueCapRounds-1 && b.bwEst > 0 && b.bwEst < effRate:
		effRate = b.bwEst
	case b.queuedRounds == queueSuppressRounds && b.bwEst > 0 && b.bwEst*1.125 < effRate:
		effRate = b.bwEst * 1.125
	}
	if b.burstCapBps > 0 {
		if capRate := b.burstCapBps * 0.95; capRate < effRate {
			effRate = capRate
		}
	}
	if effRate < minBps {
		effRate = minBps
	}
	return congestion.ByteCount(effRate)
}

func (b *BrutalSender) SetRTTStatsProvider(rttStats congestion.RTTStatsProvider) {
	b.rttStats = rttStats
}

func (b *BrutalSender) TimeUntilSend(bytesInFlight congestion.ByteCount) monotime.Time {
	return b.pacer.TimeUntilSend()
}

func (b *BrutalSender) HasPacingBudget(now monotime.Time) bool {
	return b.pacer.Budget(now) >= b.maxDatagramSize
}

func (b *BrutalSender) CanSend(bytesInFlight congestion.ByteCount) bool {
	return bytesInFlight <= b.GetCongestionWindow()
}

func (b *BrutalSender) GetCongestionWindow() congestion.ByteCount {
	if b.rttStats == nil {
		return 10240
	}
	rtt := b.rttStats.SmoothedRTT()
	if rtt <= 0 {
		return 10240
	}
	if b.minRTT > 0 {
		if rtt < b.minRTT {
			rtt = b.minRTT
		} else if rtt > 2*b.minRTT {
			rtt = 2 * b.minRTT
		}
	}
	cwnd := congestion.ByteCount(float64(b.pacingRate()) * rtt.Seconds() * congestionWindowMultiplier)
	if cwnd < b.maxDatagramSize {
		cwnd = b.maxDatagramSize
	}
	return cwnd
}

func (b *BrutalSender) OnPacketSent(sentTime monotime.Time, bytesInFlight congestion.ByteCount,
	packetNumber congestion.PacketNumber, bytes congestion.ByteCount, isRetransmittable bool,
) {
	b.pacer.SentPacket(sentTime, bytes)
	if !isRetransmittable {
		return
	}
	if packetNumber > b.lastSentPacket {
		b.lastSentPacket = packetNumber
	}
	b.roundSentBytes += uint64(bytes)
	if inflight := bytesInFlight + bytes; inflight > b.roundMaxInFlight {
		b.roundMaxInFlight = inflight
	}
}

func (b *BrutalSender) OnPacketAcked(number congestion.PacketNumber, ackedBytes congestion.ByteCount,
	priorInFlight congestion.ByteCount, eventTime monotime.Time,
) {
}

func (b *BrutalSender) OnCongestionEvent(number congestion.PacketNumber, lostBytes congestion.ByteCount,
	priorInFlight congestion.ByteCount,
) {
}

func (b *BrutalSender) isQueueBuilding() bool {
	if b.minRTT <= 0 || b.standingRTT <= 0 || b.rttStats == nil {
		return false
	}
	slack := b.minRTT / 2
	if md := b.rttStats.MeanDeviation() / 2; md > slack {
		slack = md
	}
	if 2*time.Millisecond > slack {
		slack = 2 * time.Millisecond
	}
	return b.standingRTT > b.minRTT+slack
}

func (b *BrutalSender) OnCongestionEventEx(priorInFlight congestion.ByteCount, eventTime monotime.Time, ackedPackets []congestion.AckedPacketInfo, lostPackets []congestion.LostPacketInfo) {
	if priorInFlight > b.roundMaxInFlight {
		b.roundMaxInFlight = priorInFlight
	}
	if b.rttStats != nil {
		if lr := b.rttStats.LatestRTT(); lr > 0 {
			if b.minRTT <= 0 || lr < b.minRTT || (b.queuedRounds == 0 && eventTime.Sub(b.minRTTAt) > minRTTWindow) {
				b.minRTT = lr
				b.minRTTAt = eventTime
			} else if lr <= b.minRTT+b.minRTT/8 {
				b.minRTTAt = eventTime
			}
			if b.roundMinRTT <= 0 || lr < b.roundMinRTT {
				b.roundMinRTT = lr
			}
		}
	}

	if len(ackedPackets) > 0 {
		for _, p := range ackedPackets {
			b.roundAckedBytes += uint64(p.BytesAcked)
		}
		lastAcked := ackedPackets[len(ackedPackets)-1].PacketNumber
		if b.currentRoundTripEnd < 0 || lastAcked > b.currentRoundTripEnd {
			maxRoundDur := time.Second
			if b.minRTT > 0 && 4*b.minRTT > maxRoundDur {
				maxRoundDur = 4 * b.minRTT
			}
			roundSample := 0.0
			roundAppLimited := true
			if !b.roundStartAt.IsZero() && b.roundAckedBytes > 0 {
				dur := eventTime.Sub(b.roundStartAt)
				if dur >= 10*time.Millisecond && dur <= maxRoundDur {
					sample := float64(b.roundAckedBytes) / dur.Seconds()
					roundSample = sample
					roundAppLimited = float64(b.roundSentBytes) < 0.75*float64(b.pacingRate())*dur.Seconds() &&
						b.roundMaxInFlight < b.GetCongestionWindow()/2
					if !roundAppLimited {
						if b.bwEst <= 0 {
							b.bwEst = sample
						} else {
							b.bwEst = 0.75*b.bwEst + 0.25*sample
						}
					} else if b.bwEst > 0 && sample > b.bwEst {
						b.bwEst = 0.75*b.bwEst + 0.25*sample
					}
				}
			}
			b.roundAckedBytes = 0
			b.roundSentBytes = 0
			b.roundMaxInFlight = 0
			b.roundStartAt = eventTime
			b.currentRoundTripEnd = b.lastSentPacket
			if b.roundMinRTT > 0 {
				b.prevStandingRTT = b.standingRTT
				b.standingRTT = b.roundMinRTT
			}
			b.roundMinRTT = 0
			curLoss := 0.0
			if total := b.lossAcked + b.lossLost; total >= 16 {
				curLoss = b.lossLost / total
			}
			b.observeBurstPolicer(eventTime, roundSample, roundAppLimited, curLoss)
			if b.isQueueBuilding() {
				if b.queuedRounds >= queueCapRounds {
					b.drainRounds++
				}
				if b.queuedRounds < maxQueuedRounds {
					b.queuedRounds++
				}
				stableForRebase := curLoss < 0.08 && b.standingRTT > 0 &&
					b.standingRTT <= 4*b.minRTT+200*time.Millisecond &&
					(b.prevStandingRTT <= 0 || b.standingRTT <= (b.prevStandingRTT*115)/100)
				if b.drainRounds >= drainRefreshRounds && stableForRebase {
					b.minRTT = b.standingRTT
					b.minRTTAt = eventTime
					b.queuedRounds = 0
					b.drainRounds = 0
				}
			} else {
				b.drainRounds = 0
				if b.queuedRounds > 0 {
					b.queuedRounds--
				}
			}
		}
	}

	if !b.lossAt.IsZero() {
		dt := eventTime.Sub(b.lossAt).Seconds()
		if dt > 0 {
			d := math.Exp(-dt / lossTau.Seconds())
			b.lossAcked *= d
			b.lossLost *= d
		}
	}
	b.lossAt = eventTime
	b.lossAcked += float64(len(ackedPackets))
	b.lossLost += float64(len(lostPackets))

	b.updateAckRate(int64(time.Duration(eventTime) / time.Second))
}

func (b *BrutalSender) observeBurstPolicer(now monotime.Time, sample float64, appLimited bool, loss float64) {
	if b.burstCapBps > 0 {
		if now.Sub(b.burstCapAt) > 60*time.Second || (loss < 0.05 && sample > b.burstCapBps*1.25) {
			b.burstCleanRounds++
			if b.burstCleanRounds >= 2 || now.Sub(b.burstCapAt) > 60*time.Second {
				b.burstCapBps = 0
				b.burstCleanRounds = 0
			}
		} else {
			b.burstCleanRounds = 0
		}
	}
	if loss < 0.15 && !appLimited && sample >= minBps {
		if b.burstStartAt.IsZero() {
			b.burstStartAt = now
			b.burstPeakBps = sample
			b.burstPeakAt = now
			b.burstCliffStreak = 0
			b.burstCliffSum = 0
			b.burstCliffCnt = 0
			return
		}
		if now.Sub(b.burstStartAt) > 4*time.Second && b.burstCliffStreak == 0 {
			b.burstStartAt = 0
			b.burstPeakBps = 0
			return
		}
		if sample > b.burstPeakBps {
			b.burstPeakBps = sample
			b.burstPeakAt = now
		}
		b.burstCliffStreak = 0
		b.burstCliffSum = 0
		b.burstCliffCnt = 0
		return
	}
	if b.burstStartAt.IsZero() || b.burstPeakBps < minBps*2.0 {
		return
	}
	inWin := now.Sub(b.burstStartAt) >= 250*time.Millisecond && now.Sub(b.burstPeakAt) <= 3500*time.Millisecond
	if !inWin {
		if now.Sub(b.burstPeakAt) > 3500*time.Millisecond {
			b.burstStartAt = 0
			b.burstPeakBps = 0
			b.burstCliffStreak = 0
			b.burstCliffSum = 0
			b.burstCliffCnt = 0
		}
		return
	}
	if loss > 0.15 && sample > 0 && sample <= b.burstPeakBps/2.0 {
		b.burstCliffStreak++
		steady := sample
		if steady < minBps {
			steady = minBps
		}
		b.burstCliffSum += steady
		b.burstCliffCnt++
		if b.burstCliffStreak >= 2 {
			capBps := b.burstCliffSum / float64(b.burstCliffCnt)
			if steady >= minBps && steady < capBps {
				capBps = steady
			}
			b.burstCapBps = capBps
			b.burstCapAt = now
			b.burstCleanRounds = 0
			b.burstStartAt = 0
			b.burstPeakBps = 0
			b.burstCliffStreak = 0
			b.burstCliffSum = 0
			b.burstCliffCnt = 0
		}
	}
}

func (b *BrutalSender) SetMaxDatagramSize(size congestion.ByteCount) {
	b.maxDatagramSize = size
	b.pacer.SetMaxDatagramSize(size)
	if b.debug {
		b.debugPrint("SetMaxDatagramSize: %d", size)
	}
}

func (b *BrutalSender) updateAckRate(currentTimestamp int64) {
	total := b.lossAcked + b.lossLost
	if total < minSampleCount {
		b.ackRate = 1.0
		return
	}
	rate := b.lossAcked / total
	if rate < minAckRate {
		rate = minAckRate
	}
	b.ackRate = rate
	if b.canPrintAckRate(currentTimestamp) {
		b.lastAckPrintTimestamp = currentTimestamp
		b.debugPrint("ACK rate=%.2f queuedRounds=%d pacing=%d", rate, b.queuedRounds, b.pacingRate())
	}
}

func (b *BrutalSender) InSlowStart() bool {
	return false
}

func (b *BrutalSender) InRecovery() bool {
	return false
}

func (b *BrutalSender) MaybeExitSlowStart() {}

func (b *BrutalSender) OnRetransmissionTimeout(packetsRetransmitted bool) {
	if packetsRetransmitted {
		b.lossAcked = 0
		b.lossLost = 0
		b.ackRate = 1.0
		b.queuedRounds = 0
		b.drainRounds = 0
		b.bwEst = 0
		b.roundMinRTT = 0
		b.roundAckedBytes = 0
		b.roundSentBytes = 0
		b.roundMaxInFlight = 0
		b.roundStartAt = 0
	}
}

func (b *BrutalSender) canPrintAckRate(currentTimestamp int64) bool {
	return b.debug && currentTimestamp-b.lastAckPrintTimestamp >= debugPrintInterval
}

func (b *BrutalSender) debugPrint(format string, a ...any) {
	if b.logger != nil {
		b.logger.Debug("[brutal] ", fmt.Sprintf(format, a...))
	}
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}
