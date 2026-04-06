package main

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	logd "github.com/Veerl1br"
	internal "github.com/Veerl1br/internal"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())

	config := "postgresql://verl1br:root@localhost:5432/logd"
	pool, err := pgxpool.New(ctx, config)
	if err != nil {
		fmt.Println("new db")
		cancel()
		return
	}
	ticker := time.NewTicker(5 * time.Second)

	logRepo := internal.NewLogRepository(pool)

	go func() {
		for {
			select {
			case <-ticker.C:

				resp, err := http.Head("https://www.google.com")
				if err != nil {
					fmt.Println(err)
					cancel()
					pool.Close()
					return
				}

				fmt.Println(resp)
				rawLog := logd.RawLog{
					Data:       resp.Header,
					Source:     logd.SourceHTTP,
					ReceivedAt: time.Now(),
					RemoteAddr: resp.Request.RemoteAddr,
				}

				ch1 := make(chan logd.RawLog)
				ch2 := make(chan logd.RawLog)
				ch3 := make(chan logd.RawLog)

				generator := func() {
					ch1 <- rawLog
					ch2 <- rawLog
					ch3 <- rawLog
				}

				go func() {
					generator()

					close(ch1)
					close(ch2)
					close(ch3)
				}()

				ch := internal.FanIn(ctx, ch1, ch2, ch3)
				parse := internal.ParseStage(ctx, ch)
				er := internal.EnrichStage(ctx, parse)
				db, alert := internal.RouteStage(ctx, er)
				writer := internal.NewDBWriter(db, pool)

				wg := &sync.WaitGroup{}
				wg.Add(2)
				go func() {
					for v := range alert {
						fmt.Println(v)
					}
					wg.Done()
				}()

				go func() {
					if err := writer.Run(ctx); err != nil {
						fmt.Println(err)

						return
					}
					wg.Done()
				}()

				wg.Wait()
				resp.Body.Close()
			}
		}
	}()

	// тут будет просто получение из базы данных определенные логи
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		services := logRepo.Get(r.Context())

		fmt.Println(services)

		for _, v := range services {
			fmt.Fprintf(w, v)
		}
	})

	fmt.Println("Server starting on :9000...")
	http.ListenAndServe(":9000", nil)
	cancel()
	pool.Close()
}
