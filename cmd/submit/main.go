// 模拟商家点击“导出”：创建任务，等待结束，打印任务树。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"mini-taskx/api"
	"mini-taskx/client"
	"mini-taskx/export"
)

func main() {
	serverURL := flag.String("server", "http://127.0.0.1:18080", "服务端地址")
	total := flag.Int("total", 10, "导出多少个联系人")
	timeout := flag.Duration("timeout", 30*time.Second, "最多等多久")
	flag.Parse()
	log.SetFlags(log.Ltime)

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	c := client.New(client.Options{ServerURL: *serverURL})
	id, err := c.Push(ctx, export.RootName, export.RootParams{Total: *total})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("[商家] 点击导出，任务编号 %s", id)

	for {
		tree, err := c.Tree(ctx, id)
		if err != nil {
			log.Fatal(err)
		}
		if tree.Status == api.Success || tree.Status == api.Fail {
			fmt.Println("\n最终的任务树：")
			show(tree, 0)
			if tree.Status == api.Fail {
				log.Fatal("导出失败")
			}
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func show(n api.TreeNode, level int) {
	fmt.Printf("%s%s  状态=%s  最后由 %s 执行  共领取 %d 次\n", strings.Repeat("    ", level), n.ID, n.Status, n.Worker, n.Attempt)
	for _, child := range n.Children {
		show(child, level+1)
	}
}
