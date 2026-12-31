// 服务端进程：独立启动，不包含任何业务代码。
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"time"

	"mini-taskx/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18080", "监听地址")
	beatTimeout := flag.Duration("beat-timeout", 3*time.Second, "多久没心跳算宕机")
	flag.Parse()
	log.SetFlags(log.Ltime)

	s := server.New(*beatTimeout)
	go s.RunScanner(context.Background(), 500*time.Millisecond)
	log.Printf("[服务端] 启动，监听 %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, s.Handler()))
}
