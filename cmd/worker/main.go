// 业务进程：相当于 sp-market，内嵌客户端 SDK 和业务执行器。
package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"
	"time"

	"mini-taskx/client"
	"mini-taskx/export"
)

func main() {
	name := flag.String("name", "机器A", "机器名")
	serverURL := flag.String("server", "http://127.0.0.1:18080", "服务端地址")
	concurrency := flag.Int("concurrency", 2, "最多同时执行几个任务")
	dir := flag.String("dir", "out", "导出目录，多台机器要共用")
	failOnce := flag.Int("fail-once", 0, "第几片首次执行时报错")
	crashOn := flag.Int("crash-on", 0, "执行到第几片时宕机")
	flag.Parse()
	log.SetFlags(log.Ltime)
	if *concurrency < 1 {
		log.Fatal("concurrency 至少为 1")
	}

	c := client.New(client.Options{
		ServerURL:    *serverURL,
		Worker:       *name,
		Concurrency:  *concurrency,
		BeatInterval: time.Second,
		MaxRetry:     3,
		RetryDelay:   time.Second,
	},
		export.Root{Worker: *name, Dir: *dir},
		export.Part{Worker: *name, Dir: *dir, FailOnce: *failOnce, CrashOn: *crashOn},
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Printf("[%s] 启动，开始要任务", *name)
	c.Start(ctx)
}
