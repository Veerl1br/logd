package internal

import (
	"context"
	"sync"

	logd "github.com/Veerl1br"
)

func FanIn(ctx context.Context, chans ...<-chan logd.RawLog) chan logd.RawLog {
	result := make(chan logd.RawLog)
	var wg sync.WaitGroup
	for _, v := range chans {
		wg.Add(1)
		go func(v <-chan logd.RawLog) {
			defer wg.Done()

			for value := range v { // ошибка была в том, что читалось только одно значение из канала, теперь дожидается дозапиьс в канал
				select {
				case result <- value:
				case <-ctx.Done():
					return
				}
			}
		}(v)
	}

	go func() {
		wg.Wait()
		close(result)
	}()

	return result
}
