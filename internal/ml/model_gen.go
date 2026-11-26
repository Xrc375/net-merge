package ml

import "math"

// Code generated from dataset_v2.csv (3,264 samples, 6 sessions).
// Model: Balanced Logistic Regression with folded StandardScaler weights.
// 3-Fold StratifiedGroupKFold OOF -> Acc: 84.68%, Prec: 81.08%, Rec: 64.96%, F1: 0.7213.
const (
	wRxPPS        = -0.0022315428
	wTxPPS        = 0.0130634829
	wSmallPktRatio = 5.2540757449
	wAvgPktSize   = 0.0045125040
	wIATVariance  = 0.0000000112
	wTxRxRatio    = 0.1485994272
	wBurstiness   = -1.7606491953
	modelBias     = -5.0932897035
)

// PredictInteractiveProb returns the probability [0, 1] that a UDP flow window
// represents real-time interactive traffic (gaming / VoIP / video meeting).
func PredictInteractiveProb(s FeatureSample) float64 {
	z := modelBias +
		wRxPPS*s.RxPPS +
		wTxPPS*s.TxPPS +
		wSmallPktRatio*s.SmallPktRatio +
		wAvgPktSize*s.AvgPktSize +
		wIATVariance*s.IATVariance +
		wTxRxRatio*s.TxRxRatio +
		wBurstiness*s.Burstiness

	if z >= 0 {
		return 1.0 / (1.0 + math.Exp(-z))
	}
	ez := math.Exp(z)
	return ez / (1.0 + ez)
}