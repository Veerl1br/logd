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
	resp, err := http.Head("https://www.google.com")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer resp.Body.Close()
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
		ch1 <- rawLog
		ch2 <- rawLog
		ch3 <- rawLog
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

	writer := internal.NewDBWiriter(db, pool)
	wr := make(chan int)

	go func() {
		if err := writer.Run(ctx); err != nil {
			log.Fatal("db")
			wr <- 1
			return
		}
		wr <- 1
	}()

	<-wr
}
