# Multi-Container Runtime

## Team Information

- Team member 1: `<name>`, `<SRN>`
- Team member 2: `<name>`, `<SRN>`

Replace the placeholders above before submission.

## Project Summary

This project implements a lightweight multi-container runtime in `engine.c` and a kernel-space memory monitor in `monitor.c`.

- `engine` runs either as a long-lived supervisor or as a short-lived CLI client.
- The supervisor manages multiple isolated containers concurrently.
- Container stdout and stderr flow through a bounded-buffer logging pipeline before being persisted to per-container log files.
- The supervisor communicates with the kernel monitor through `ioctl` on `/dev/container_monitor`.
- The kernel monitor tracks host PIDs, emits soft-limit warnings, and kills processes that exceed hard limits.

## Repository Layout

- `engine.c`: user-space runtime, supervisor, CLI, IPC, logging, metadata, signal handling
- `monitor.c`: kernel module for memory tracking and enforcement
- `monitor_ioctl.h`: shared `ioctl` definitions
- `cpu_hog.c`: CPU-bound workload for scheduling experiments
- `io_pulse.c`: I/O-bound workload for scheduling experiments
- `memory_hog.c`: memory-growth workload for soft/hard limit testing
- `setup_rootfs.sh`: helper script to prepare isolated rootfs copies for demos
- `Makefile`: full build entry point
- `boilerplate/Makefile`: CI-safe smoke-check build entry point required by GitHub Actions

## Build, Load, and Run Instructions

### 1. Install dependencies

```bash
sudo apt update
sudo apt install -y build-essential linux-headers-$(uname -r) busybox-static mokutil
```

### 2. Run environment preflight

```bash
cd boilerplate
chmod +x environment-check.sh
sudo ./environment-check.sh
cd ..
```

### 3. Build the project

```bash
make
```

For the inherited CI smoke check:

```bash
make -C boilerplate ci
```

### 4. Prepare rootfs copies

The runtime enforces the project rule that no two live containers may share the same writable rootfs. The helper script creates `rootfs-base` plus separate writable copies for the demo runs.

```bash
chmod +x ./setup_rootfs.sh
./setup_rootfs.sh
```

This produces:

- `rootfs-base`
- `rootfs-alpha`
- `rootfs-beta`
- `rootfs-mem`
- `rootfs-nice0`
- `rootfs-nice19`

### 5. Load the kernel module

```bash
sudo insmod monitor.ko
ls -l /dev/container_monitor
```

### 6. Start the supervisor

```bash
sudo ./engine supervisor ./rootfs-base
```

The supervisor listens on `/tmp/mini_runtime.sock`.

### 7. Use the CLI

```bash
sudo ./engine start alpha ./rootfs-alpha "/cpu_hog 30" --soft-mib 40 --hard-mib 64
sudo ./engine start beta ./rootfs-beta "/io_pulse 30" --soft-mib 50 --hard-mib 80
sudo ./engine ps
sudo ./engine logs alpha
sudo ./engine stop alpha
sudo ./engine stop beta
```

### 8. Foreground `run` example

```bash
sudo ./engine run oneshot ./rootfs-alpha "/cpu_hog 5"
echo $?
```

`run` waits for container exit and returns the container exit code, or `128 + signal` if the container is signaled. If the `run` client receives `SIGINT` or `SIGTERM`, it forwards a stop request to the supervisor and keeps waiting for the final status.

### 9. Inspect kernel log output

```bash
dmesg | tail -n 50
```

### 10. Unload the kernel module

```bash
sudo rmmod monitor
```

## Demo Sequence

Use two terminals.

### Terminal 1

```bash
sudo ./engine supervisor ./rootfs-base
```

### Terminal 2

#### Demo 1 and 2: start containers and show metadata

```bash
sudo ./engine start alpha ./rootfs-alpha "/cpu_hog 30" --soft-mib 40 --hard-mib 64
sudo ./engine start beta ./rootfs-beta "/io_pulse 30" --soft-mib 50 --hard-mib 80
sudo ./engine ps
```

#### Demo 3: show logs

```bash
sudo ./engine logs alpha
```

#### Demo 4: show IPC socket

```bash
ls -la /tmp/mini_runtime.sock
```

#### Demo 5 and 6: memory-limit test

```bash
sudo ./engine start mem-test ./rootfs-mem "/memory_hog 80" --soft-mib 32 --hard-mib 48
sleep 20
sudo ./engine ps
sudo dmesg | grep -E "SOFT LIMIT|HARD LIMIT"
```

#### Demo 7: scheduling experiment

```bash
sudo ./engine start nice0 ./rootfs-nice0 "/cpu_hog 10" --nice 0
sudo ./engine start nice19 ./rootfs-nice19 "/cpu_hog 10" --nice 19
sleep 12
sudo ./engine logs nice0 | head -5
sudo ./engine logs nice19 | head -5
```

#### Demo 8: clean teardown

```bash
sudo ./engine stop alpha
sudo ./engine stop beta
sudo ./engine stop mem-test
sudo ./engine stop nice0
sudo ./engine stop nice19
ps aux | grep defunct | grep -v grep || echo "No zombies - clean!"
```

## Screenshots Checklist

Include annotated screenshots showing:

1. Multiple containers running under one supervisor
2. `engine ps` metadata output
3. Per-container logs written through the bounded-buffer pipeline
4. CLI to supervisor IPC over the UNIX socket
5. Soft-limit warning in `dmesg`
6. Hard-limit kill in `dmesg` and reflected in `engine ps`
7. Scheduling experiment results
8. Clean teardown with no zombies and clean supervisor exit

## Design Decisions and Tradeoffs

### Namespace isolation

- Choice: `clone()` with `CLONE_NEWPID | CLONE_NEWUTS | CLONE_NEWNS`, then `chroot()` into a per-container rootfs and mount `/proc` inside the new root.
- Tradeoff: `chroot()` is simpler than `pivot_root()`, but `pivot_root()` is harder to escape and more complete for filesystem isolation.
- Why this was the right call: it keeps the runtime small and focused on the assignment while still exercising namespace and mount mechanics directly.

### Supervisor architecture

- Choice: a single long-running parent supervisor owns container metadata, logging, and reaping.
- Tradeoff: a single process simplifies coordination but centralizes responsibility, so correct synchronization and signal handling become critical.
- Why this was the right call: it gives one place to track lifecycle state, answer CLI requests, and avoid zombie leaks.

### IPC and logging

- Choice: a UNIX domain socket handles CLI control requests while container stdout and stderr use dedicated pipes into a bounded shared log buffer.
- Tradeoff: using two IPC paths is more code than writing directly to stdout, but it cleanly separates control traffic from log traffic.
- Why this was the right call: the separation matches the project architecture and makes producer-consumer behavior explicit.

### Kernel monitor

- Choice: the kernel module keeps a linked list of monitored host PIDs and checks RSS from a delayed workqueue.
- Tradeoff: a workqueue is slightly more complex than a timer callback, but it runs in sleepable process context, which is required for `get_task_mm()` and mutex-protected list access.
- Why this was the right call: enforcing memory policy from kernel space avoids races and privilege problems that a user-space-only monitor would have.

### Scheduling experiments

- Choice: use `cpu_hog` and `io_pulse` plus configurable `nice` values.
- Tradeoff: synthetic workloads are simpler than real applications, but they expose scheduler behavior more clearly.
- Why this was the right call: the outputs are easy to compare and explain in a report.

## Engineering Analysis

### 1. Isolation Mechanisms

The runtime uses PID, UTS, and mount namespaces to give each container its own process tree view, hostname, and mount table. `chroot()` changes the process-visible filesystem root to a container-specific directory so the process resolves `/` inside that rootfs instead of the host root. Mounting `/proc` inside the container matters because `/proc` is generated by the kernel for the calling namespace context. Even with these namespaces, all containers still share the same host kernel. System-call implementation, kernel memory, CPU scheduling, and global kernel policy remain shared.

### 2. Supervisor and Process Lifecycle

The long-running supervisor exists because containers are not useful if their parent disappears after launch. A stable parent can create children, track metadata, expose a control plane, receive lifecycle events, and reap dead children. Reaping matters because an exited child remains as a zombie until its parent collects status with `waitpid()`. The supervisor is also the natural place to remember why a container exited: normal completion, manual stop flow, or hard-limit kill.

### 3. IPC, Threads, and Synchronization

The runtime uses two IPC mechanisms.

- Control plane: UNIX domain socket between CLI clients and the supervisor
- Logging plane: per-container pipes from stdout and stderr into the supervisor

The logging path uses a bounded buffer shared by producer and consumer threads. Without a mutex, simultaneous producers could corrupt the head, tail, or count fields. Without condition variables, producers would either busy-wait when the buffer is full or consumers would busy-wait when it is empty. The metadata table has its own mutex because container state updates, `ps`, `stop`, and the reaper thread all touch the same structures concurrently. Separating metadata synchronization from log-buffer synchronization prevents unrelated operations from blocking each other unnecessarily.

### 4. Memory Management and Enforcement

RSS measures resident physical memory currently mapped into a process address space. It does not include every possible cost of a process, such as all kernel bookkeeping or memory that has been swapped out. A soft limit and a hard limit represent different policies: soft limits warn that a process is entering dangerous territory, while hard limits enforce a stop condition. Enforcement belongs in kernel space because the kernel can observe process memory directly and act with authoritative privilege. A user-space monitor can notice growth, but it is subject to scheduling delay and cannot enforce policy as reliably.

### 5. Scheduling Behavior

The scheduling experiments demonstrate how Linux balances fairness, responsiveness, and throughput. Two CPU-bound containers compete primarily for CPU time, so `nice` values visibly change progress and completion characteristics. When a CPU-bound workload runs beside an I/O-bound workload, the I/O-bound task tends to stay responsive because it frequently blocks and wakes, which changes how the scheduler treats it. The goal is not strict determinism; the goal is to show how scheduler policy becomes visible through measurable differences in runtime progress.

## Scheduler Experiment Results

Fill this section with your measured data from the VM-based run. A simple format is enough.

| Experiment | Workloads | Configuration | Observed Result | Explanation |
| --- | --- | --- | --- | --- |
| CPU vs CPU | `cpu_hog` vs `cpu_hog` | `nice 0` vs `nice 19` | Replace with measured output | Lower nice value should receive a larger CPU share |
| CPU vs I/O | `cpu_hog` vs `io_pulse` | same nice | Replace with measured output | I/O-bound workload remains responsive because it sleeps often |

## Notes for the Evaluator

- The supervisor socket is `/tmp/mini_runtime.sock`.
- Log files are written under `/tmp/mini_runtime_logs/`.
- The runtime rejects concurrent reuse of the same writable rootfs to match the project specification.
- `engine ps` shows final state and exit code so manual stops can be distinguished from hard-limit kills.
