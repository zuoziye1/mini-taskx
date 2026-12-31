#!/bin/bash
# 用法：./demo.sh normal   两台机器并行，第 3 片失败一次后重试
#       ./demo.sh crash    机器B 执行第 2 片时宕机，由机器A 接手
set -e
cd "$(dirname "$0")"
mode="${1:-normal}"
if [ "$mode" != "normal" ] && [ "$mode" != "crash" ]; then
  echo "用法：./demo.sh [normal|crash]"
  exit 1
fi

go build -o bin/ ./cmd/...
dir="out/$mode"

# 退出时只关闭本脚本启动的进程，后启动的先关，服务端最后关
pids=""
cleanup() {
  for pid in $pids; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT

bin/server &
server_pid=$!
pids="$server_pid"
sleep 1
if ! kill -0 "$server_pid" 2>/dev/null; then
  echo "服务端启动失败，请检查 18080 端口是否被占用"
  exit 1
fi

if [ "$mode" = "normal" ]; then
  bin/worker -name 机器A -dir "$dir" -fail-once 3 &
  pids="$! $pids"
  bin/worker -name 机器B -dir "$dir" -fail-once 3 &
  pids="$! $pids"
  bin/submit
else
  # 先只启动机器B，让它领走全部 3 片，并在第 2 片宕机
  bin/worker -name 机器B -dir "$dir" -concurrency 3 -crash-on 2 &
  crash_pid=$!
  pids="$crash_pid $pids"
  bin/submit &
  submit_pid=$!
  pids="$submit_pid $pids"
  wait "$crash_pid" || true
  echo "------ 机器B 已宕机，启动机器A ------"
  bin/worker -name 机器A -dir "$dir" &
  pids="$! $pids"
  wait "$submit_pid"
fi

echo
echo "合并后的文件 $dir/task-1.csv："
cat "$dir/task-1.csv"
