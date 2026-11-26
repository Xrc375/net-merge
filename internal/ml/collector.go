package ml

import (
	"encoding/csv"
	"fmt"
	"math"
	"os"
	"strconv"
	"sync"
	"time"
)

type FeatureSample struct {
	RxPPS         float64
	TxPPS         float64
	SmallPktRatio float64
	AvgPktSize    float64
	IATVariance   float64
	TxRxRatio     float64 // 新增：上下行封包比 Tx / (Rx + 1)
	Burstiness    float64 // 新增：2秒內4個0.5s子窗的封包突發度 (CV: 0 ~ 1.732)
}

var (
	csvOnce    sync.Once
	csvMu      sync.Mutex
	csvWriter  *csv.Writer
	csvEnabled bool
	csvLabel   int
	csvSession string
)

func initSharedCSV(defaultPath string) {
	csvOnce.Do(func() {
		val := os.Getenv("NETMERGE_COLLECT_LABEL")
		if val == "" {
			return
		}
		label, err := strconv.Atoi(val)
		if err != nil {
			return
		}

		// 允許透過環境變數指定新檔名，避免與舊版 6 欄 CSV 格式衝突
		csvPath := os.Getenv("NETMERGE_COLLECT_PATH")
		if csvPath == "" {
			csvPath = defaultPath
		}
		csvSession = os.Getenv("NETMERGE_COLLECT_SESSION")
		if csvSession == "" {
			csvSession = "default"
		}

		f, err := os.OpenFile(csvPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[ML] 無法開啟錄製檔 %s: %v\n", csvPath, err)
			return
		}
		w := csv.NewWriter(f)
		if stat, _ := f.Stat(); stat.Size() == 0 {
			_ = w.Write([]string{
				"session_id",
				"rx_pps", "tx_pps", "small_ratio", "avg_size",
				"iat_var", "tx_rx_ratio", "burstiness", "label",
			})
			w.Flush()
		}
		csvWriter = w
		csvLabel = label
		csvEnabled = true
		fmt.Fprintf(os.Stderr, "[ML] 特徵錄製已啟動：session=%s label=%d -> %s\n", csvSession, csvLabel, csvPath)
	})
}

type WindowCollector struct {
	windowStart time.Time
	lastPktTime time.Time
	rxCount     int
	txCount     int
	smallCount  int
	totalBytes  int
	iatCount    int
	sumIATMs    float64
	sumIATMsSq  float64
	subPkts     [4]int // 4 個 0.5 秒子窗封包數
}

func NewWindowCollector(csvPath string) *WindowCollector {
	initSharedCSV(csvPath)
	return &WindowCollector{windowStart: time.Now()}
}

// RecordPacket 呼叫端需自行持有鎖（flowconn.go 的 u.mu 已保護）
func (c *WindowCollector) RecordPacket(pktBytes int, isRx bool, now time.Time) (FeatureSample, bool) {
	if isRx {
		c.rxCount++
	} else {
		c.txCount++
	}
	if pktBytes < 1200 {
		c.smallCount++
	}
	c.totalBytes += pktBytes

	elapsed := now.Sub(c.windowStart).Seconds()
	subIdx := int(elapsed / 0.5)
	if subIdx < 0 {
		subIdx = 0
	} else if subIdx > 3 {
		subIdx = 3
	}
	c.subPkts[subIdx]++

	if !c.lastPktTime.IsZero() {
		dtMs := float64(now.Sub(c.lastPktTime).Microseconds()) / 1000.0
		if dtMs >= 0 {
			c.sumIATMs += dtMs
			c.sumIATMsSq += dtMs * dtMs
			c.iatCount++
		}
	}
	c.lastPktTime = now

	if elapsed < 2.0 {
		return FeatureSample{}, false
	}

	totalPkts := c.rxCount + c.txCount
	var smallRatio, avgSize, iatVar, burstiness float64
	if totalPkts > 0 {
		smallRatio = float64(c.smallCount) / float64(totalPkts)
		avgSize = float64(c.totalBytes) / float64(totalPkts)

		meanSub := float64(totalPkts) / 4.0
		var sumSq float64
		for _, cnt := range c.subPkts {
			d := float64(cnt) - meanSub
			sumSq += d * d
		}
		burstiness = math.Sqrt(sumSq/4.0) / meanSub
	}
	if c.iatCount > 1 {
		mean := c.sumIATMs / float64(c.iatCount)
		iatVar = (c.sumIATMsSq / float64(c.iatCount)) - (mean * mean)
		if iatVar < 0 {
			iatVar = 0
		}
	}

	rxPPS := float64(c.rxCount) / elapsed
	txPPS := float64(c.txCount) / elapsed
	txRxRatio := txPPS / (rxPPS + 1.0)

	sample := FeatureSample{
		RxPPS:         rxPPS,
		TxPPS:         txPPS,
		SmallPktRatio: smallRatio,
		AvgPktSize:    avgSize,
		IATVariance:   iatVar,
		TxRxRatio:     txRxRatio,
		Burstiness:    burstiness,
	}

	// 至少 4 個封包/2秒才寫入，避免零星背景心跳包污染資料集
	if csvEnabled && totalPkts >= 4 {
		csvMu.Lock()
		_ = csvWriter.Write([]string{
			csvSession,
			fmt.Sprintf("%.4f", sample.RxPPS),
			fmt.Sprintf("%.4f", sample.TxPPS),
			fmt.Sprintf("%.4f", sample.SmallPktRatio),
			fmt.Sprintf("%.2f", sample.AvgPktSize),
			fmt.Sprintf("%.4f", sample.IATVariance),
			fmt.Sprintf("%.4f", sample.TxRxRatio),
			fmt.Sprintf("%.4f", sample.Burstiness),
			strconv.Itoa(csvLabel),
		})
		csvWriter.Flush()
		csvMu.Unlock()
	}

	c.windowStart = now
	c.rxCount, c.txCount, c.smallCount, c.totalBytes, c.iatCount = 0, 0, 0, 0, 0
	c.sumIATMs, c.sumIATMsSq = 0, 0
	c.subPkts = [4]int{}
	return sample, true
}