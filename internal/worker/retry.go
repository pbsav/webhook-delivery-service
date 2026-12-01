package worker

import (
	"math/rand/v2"
	"time"
)

type RetryPolicy struct{ Base, Max time.Duration }

// Задержка растёт до Max; jitter выбирает значение от половины задержки до полной.
func (p RetryPolicy) Delay(attempt int32) time.Duration {
	delay := p.Base
	for n := int32(1); n < attempt && delay < p.Max; n++ {
		if delay > p.Max/2 {
			delay = p.Max
			break
		}
		delay *= 2
	}
	if delay > p.Max {
		delay = p.Max
	}
	lower := delay / 2
	return lower + time.Duration(rand.Int64N(int64(delay-lower)+1))
}
