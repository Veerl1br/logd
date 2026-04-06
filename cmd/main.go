package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"log"

	logd "github.com/Veerl1br"
	internal "github.com/Veerl1br/internal"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		for {
			select {
			case <-ticker.C:
				resp, err := http.Head("https://www.google.com")
				if err != nil {
					fmt.Println(err)
					return
				}

				fmt.Println(resp)
				rawLog := logd.RawLog{
					Data:       resp.Header,
					Source:     logd.SourceHTTP,
					ReceivedAt: time.Now(),
					RemoteAddr: resp.Request.RemoteAddr,
				}

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				ch1 := make(chan logd.RawLog)
				ch2 := make(chan logd.RawLog)
				ch3 := make(chan logd.RawLog)

				go func() {
					for range 3 {
						ch1 <- rawLog
						ch2 <- rawLog
						ch3 <- rawLog
					}
					close(ch1)
					close(ch2)
					close(ch3)
				}()

				ch := internal.FanIn(ctx, ch1, ch2, ch3)
				parse := internal.ParseStage(ctx, ch)
				er := internal.EnrichStage(ctx, parse)
				db, a := internal.RouteStage(ctx, er)
				for v := range a {
					fmt.Println(v)
				}

				config := "postgresql://verl1br:root@localhost:5432/logd"
				pool, err := pgxpool.New(ctx, config)
				if err != nil {
					log.Fatal("new db")
					return
				}
				defer pool.Close()

				writer := internal.NewDBWriter(db, pool)

				go func() {
					if err := writer.Run(ctx); err != nil {
						log.Fatal("db")

						return
					}
				}()

				resp.Body.Close()
			}
		}
	}()

	// тут будет просто получение из базы данных определенные логи
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "Hello, World!")
	})

	// Start the server on port 8080
	fmt.Println("Server starting on :9000...")
	http.ListenAndServe(":9000", nil)
}
