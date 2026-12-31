// Package export 是业务代码：把联系人分片导出，再合并成一个文件。
// 对应 sp-market 里的 bulkops_export_root 和 bulkops_export_run。
package export

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mini-taskx/client"
)

const (
	RootName = "export_root"
	PartName = "export_part"
	partSize = 4
)

type RootParams struct {
	Total int `json:"total"`
}

type PartParams struct {
	RootID string `json:"rootId"`
	Part   int    `json:"part"`
	From   int    `json:"from"`
	To     int    `json:"to"`
}

// Root 是父任务：Run 负责拆分，Post 负责合并。
type Root struct {
	Worker string
	Dir    string
}

func (Root) Name() string { return RootName }

func (r Root) Run(ctx context.Context, t *client.Task) error {
	var p RootParams
	if err := t.Bind(&p); err != nil {
		return err
	}
	parts := partCount(p.Total)
	log.Printf("[%s] 父任务 Run：%d 个联系人，拆成 %d 片", r.Worker, p.Total, parts)
	for i := 1; i <= parts; i++ {
		child := PartParams{RootID: t.ID, Part: i, From: (i-1)*partSize + 1, To: min(i*partSize, p.Total)}
		if err := t.AddChild(ctx, "part-"+strconv.Itoa(i), PartName, child); err != nil {
			return err
		}
	}
	return nil
}

func (r Root) Post(_ context.Context, t *client.Task, existSubFail bool) error {
	if existSubFail {
		log.Printf("[%s] 父任务 Post：有分片失败，不合并文件", r.Worker)
		return nil
	}
	var p RootParams
	if err := t.Bind(&p); err != nil {
		return err
	}
	var merged strings.Builder
	merged.WriteString("id,email\n")
	for i := 1; i <= partCount(p.Total); i++ {
		data, err := os.ReadFile(partFile(r.Dir, t.ID, i))
		if err != nil {
			return err
		}
		merged.Write(data)
	}
	target := filepath.Join(r.Dir, t.ID+".csv")
	if err := writeFile(target, merged.String()); err != nil {
		return err
	}
	log.Printf("[%s] 父任务 Post：合并完成 → %s", r.Worker, target)
	return nil
}

// Part 是子任务：导出其中一片。
type Part struct {
	Worker string
	Dir    string
	// FailOnce 让这一片第一次执行时报错，用来演示重试
	FailOnce int
	// CrashOn 执行到这一片时直接退出进程，用来演示宕机
	CrashOn int
}

func (Part) Name() string { return PartName }

func (e Part) Run(_ context.Context, t *client.Task) error {
	var p PartParams
	if err := t.Bind(&p); err != nil {
		return err
	}
	log.Printf("[%s] 开始导出第 %d 片（%d~%d）", e.Worker, p.Part, p.From, p.To)
	// 模拟查询数据的耗时
	time.Sleep(time.Second)

	if p.Part == e.CrashOn {
		// 多等一会儿，让同时执行的其他分片先完成
		time.Sleep(time.Second)
		log.Printf("[%s] 模拟宕机：第 %d 片还没做完，进程直接退出", e.Worker, p.Part)
		os.Exit(1)
	}
	if p.Part == e.FailOnce && t.Retry == 0 {
		return errors.New("模拟网络超时")
	}

	var data strings.Builder
	for id := p.From; id <= p.To; id++ {
		fmt.Fprintf(&data, "%d,user%d@example.com\n", id, id)
	}
	// 文件名固定，重跑只会覆盖，所以是幂等的
	if err := writeFile(partFile(e.Dir, p.RootID, p.Part), data.String()); err != nil {
		return err
	}
	log.Printf("[%s] 第 %d 片导出完成", e.Worker, p.Part)
	return nil
}

func (Part) Post(context.Context, *client.Task, bool) error { return nil }

func partCount(total int) int { return (total + partSize - 1) / partSize }

func partFile(dir, rootID string, part int) string {
	return filepath.Join(dir, fmt.Sprintf("%s-part-%d.csv", rootID, part))
}

// writeFile 先写临时文件再改名，避免别人读到只写了一半的内容。
func writeFile(path, content string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(content)
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
