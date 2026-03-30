package main

import (
	"context"
	"fmt"
	"sync"
)

func fanIn(ctx context.Context, chans ...<-chan int) chan int {
	result := make(chan int)
	var wg sync.WaitGroup
	for _, v := range chans {
		wg.Add(1)
		go func(v <-chan int) {
			defer wg.Done()

			select {
			case value, ok := <-v:
				if !ok {
					return
				}
				result <- value
			case <-ctx.Done():
				return
			}
		}(v)
	}

	go func() {
		wg.Wait()
		close(result)
	}()

	return result
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch1 := make(chan int)
	ch2 := make(chan int)
	ch3 := make(chan int)

	go func() {
		ch1 <- 1
		ch2 <- 2
		ch3 <- 3
	}()

	ch := fanIn(ctx, ch1, ch2, ch3)

	for v := range ch {
		fmt.Println(v)
	}
}
