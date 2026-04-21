/*
 * engine.c - Multi-container runtime supervisor + CLI
 */

#define _GNU_SOURCE

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mount.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "monitor_ioctl.h"

#define SOCKET_PATH       "/tmp/mini_runtime.sock"
#define LOG_DIR           "/tmp/mini_runtime_logs"
#define MAX_CONTAINERS    32
#define MAX_ID_LEN        64
#define MAX_CMD_LEN       1024
#define MAX_RSP_LEN       8192
#define LOG_BUF_SIZE      256
#define LOG_LINE_MAX      512
#define DEFAULT_SOFT_MIB  40UL
#define DEFAULT_HARD_MIB  64UL
#define CLONE_STACK_SIZE  (1024 * 1024)

typedef struct {
    char container_id[MAX_ID_LEN];
    char line[LOG_LINE_MAX];
} LogEntry;

typedef struct {
    LogEntry entries[LOG_BUF_SIZE];
    int head;
    int tail;
    int count;
    int done;
    pthread_mutex_t lock;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} BoundedBuffer;

typedef enum {
    STATE_UNUSED = 0,
    STATE_STARTING,
    STATE_RUNNING,
    STATE_EXITED,
    STATE_STOPPED,
    STATE_KILLED,
    STATE_HARD_LIMIT_KILLED
} ContainerState;

typedef struct {
    char rootfs[PATH_MAX];
    char command[MAX_CMD_LEN];
    char id[MAX_ID_LEN];
    int nice_val;
    int stdout_fd;
    int stderr_fd;
} CloneArgs;

typedef struct {
    char id[MAX_ID_LEN];
    char rootfs[PATH_MAX];
    char command[MAX_CMD_LEN];
    pid_t pid;
    time_t start_time;
    ContainerState state;
    unsigned long soft_mib;
    unsigned long hard_mib;
    int nice_val;
    char log_path[PATH_MAX];
    int exit_code;
    int stop_requested;
    int pipe_stdout[2];
    int pipe_stderr[2];
    int run_client_fd;
    pthread_t producer_tids[2];
    int producer_started[2];
    int producers_joined;
} Container;

typedef struct {
    int fd;
    char id[MAX_ID_LEN];
} ProducerArg;

static BoundedBuffer g_log_buf;
static Container g_containers[MAX_CONTAINERS];
static int g_num_containers = 0;
static char g_base_rootfs[PATH_MAX];
static pthread_mutex_t g_meta_lock = PTHREAD_MUTEX_INITIALIZER;
static volatile sig_atomic_t g_shutdown = 0;
static int g_monitor_fd = -1;
static pthread_t g_consumer_tid;
static pthread_t g_reaper_tid;

static volatile sig_atomic_t g_run_stop_requested = 0;
static char g_run_container_id[MAX_ID_LEN];

static void copy_cstr(char *dst, size_t dst_size, const char *src)
{
    if (dst_size == 0)
        return;
    if (!src)
        src = "";
    snprintf(dst, dst_size, "%s", src);
}

static const char *state_str(ContainerState state)
{
    switch (state) {
    case STATE_STARTING:
        return "STARTING";
    case STATE_RUNNING:
        return "RUNNING";
    case STATE_EXITED:
        return "EXITED";
    case STATE_STOPPED:
        return "STOPPED";
    case STATE_KILLED:
        return "KILLED";
    case STATE_HARD_LIMIT_KILLED:
        return "HARD_LIMIT_KILLED";
    default:
        return "UNUSED";
    }
}

static void log_buf_init(BoundedBuffer *buffer)
{
    buffer->head = 0;
    buffer->tail = 0;
    buffer->count = 0;
    buffer->done = 0;
    pthread_mutex_init(&buffer->lock, NULL);
    pthread_cond_init(&buffer->not_empty, NULL);
    pthread_cond_init(&buffer->not_full, NULL);
}

static void log_buf_finish(BoundedBuffer *buffer)
{
    pthread_mutex_lock(&buffer->lock);
    buffer->done = 1;
    pthread_cond_broadcast(&buffer->not_empty);
    pthread_cond_broadcast(&buffer->not_full);
    pthread_mutex_unlock(&buffer->lock);
}

static void log_buf_push(BoundedBuffer *buffer, const char *id, const char *line)
{
    pthread_mutex_lock(&buffer->lock);
    while (buffer->count == LOG_BUF_SIZE && !buffer->done)
        pthread_cond_wait(&buffer->not_full, &buffer->lock);

    if (!buffer->done && buffer->count < LOG_BUF_SIZE) {
        LogEntry *entry = &buffer->entries[buffer->tail];
        copy_cstr(entry->container_id, sizeof(entry->container_id), id);
        copy_cstr(entry->line, sizeof(entry->line), line);
        buffer->tail = (buffer->tail + 1) % LOG_BUF_SIZE;
        buffer->count++;
        pthread_cond_signal(&buffer->not_empty);
    }

    pthread_mutex_unlock(&buffer->lock);
}

static int log_buf_pop(BoundedBuffer *buffer, LogEntry *out)
{
    pthread_mutex_lock(&buffer->lock);
    while (buffer->count == 0 && !buffer->done)
        pthread_cond_wait(&buffer->not_empty, &buffer->lock);

    if (buffer->count == 0) {
        pthread_mutex_unlock(&buffer->lock);
        return 0;
    }

    *out = buffer->entries[buffer->head];
    buffer->head = (buffer->head + 1) % LOG_BUF_SIZE;
    buffer->count--;
    pthread_cond_signal(&buffer->not_full);
    pthread_mutex_unlock(&buffer->lock);
    return 1;
}

static int send_all(int fd, const char *buf, size_t len)
{
    size_t sent = 0;

    while (sent < len) {
        ssize_t rc = write(fd, buf + sent, len - sent);
        if (rc < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        sent += (size_t)rc;
    }

    return 0;
}

static void set_cloexec(int fd)
{
    int flags;

    if (fd < 0)
        return;

    flags = fcntl(fd, F_GETFD);
    if (flags < 0)
        return;

    (void)fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
}

static void monitor_register(const char *id, pid_t pid,
                             unsigned long soft_mib, unsigned long hard_mib)
{
    struct monitor_request req;

    if (g_monitor_fd < 0)
        return;

    memset(&req, 0, sizeof(req));
    copy_cstr(req.container_id, sizeof(req.container_id), id);
    req.pid = pid;
    req.soft_limit_bytes = soft_mib * 1024UL * 1024UL;
    req.hard_limit_bytes = hard_mib * 1024UL * 1024UL;
    (void)ioctl(g_monitor_fd, MONITOR_REGISTER, &req);
}

static void monitor_unregister(const char *id, pid_t pid)
{
    struct monitor_request req;

    if (g_monitor_fd < 0)
        return;

    memset(&req, 0, sizeof(req));
    copy_cstr(req.container_id, sizeof(req.container_id), id);
    req.pid = pid;
    (void)ioctl(g_monitor_fd, MONITOR_UNREGISTER, &req);
}

static void *consumer_thread_fn(void *arg)
{
    LogEntry entry;
    (void)arg;

    while (log_buf_pop(&g_log_buf, &entry)) {
        char path[PATH_MAX];
        FILE *log_file;
        time_t now;
        struct tm tm_now;
        char timestamp[32];

        snprintf(path, sizeof(path), "%s/%s.log", LOG_DIR, entry.container_id);

        log_file = fopen(path, "a");
        if (!log_file)
            continue;

        now = time(NULL);
        localtime_r(&now, &tm_now);
        strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", &tm_now);
        fprintf(log_file, "[%s] %s\n", timestamp, entry.line);
        fclose(log_file);
    }

    return NULL;
}

static void *producer_thread_fn(void *arg)
{
    ProducerArg *producer = (ProducerArg *)arg;
    char buf[LOG_LINE_MAX];
    char line[LOG_LINE_MAX];
    int pos = 0;

    while (1) {
        ssize_t n = read(producer->fd, buf, sizeof(buf));
        if (n < 0) {
            if (errno == EINTR)
                continue;
            break;
        }

        if (n == 0) {
            if (pos > 0) {
                line[pos] = '\0';
                log_buf_push(&g_log_buf, producer->id, line);
            }
            break;
        }

        for (ssize_t i = 0; i < n; i++) {
            if (buf[i] == '\n' || pos == LOG_LINE_MAX - 1) {
                line[pos] = '\0';
                if (pos > 0)
                    log_buf_push(&g_log_buf, producer->id, line);
                pos = 0;
                if (buf[i] != '\n' && pos < LOG_LINE_MAX - 1)
                    line[pos++] = buf[i];
            } else {
                line[pos++] = buf[i];
            }
        }
    }

    close(producer->fd);
    free(producer);
    return NULL;
}

static int container_fn(void *arg)
{
    CloneArgs *clone_args = (CloneArgs *)arg;

    if (dup2(clone_args->stdout_fd, STDOUT_FILENO) < 0)
        return 126;
    if (dup2(clone_args->stderr_fd, STDERR_FILENO) < 0)
        return 126;

    close(clone_args->stdout_fd);
    close(clone_args->stderr_fd);

    if (setpriority(PRIO_PROCESS, 0, clone_args->nice_val) != 0 && clone_args->nice_val != 0)
        perror("setpriority");

    if (mount(NULL, "/", NULL, MS_REC | MS_PRIVATE, NULL) != 0)
        perror("mount private");

    if (chroot(clone_args->rootfs) != 0) {
        perror("chroot");
        return 127;
    }
    if (chdir("/") != 0) {
        perror("chdir");
        return 127;
    }

    if (sethostname(clone_args->id, strlen(clone_args->id)) != 0)
        perror("sethostname");

    mkdir("/proc", 0555);
    if (mount("proc", "/proc", "proc", 0, NULL) != 0)
        perror("mount proc");

    execl("/bin/sh", "sh", "-c", clone_args->command, (char *)NULL);
    perror("execl");
    return 127;
}

static int running_container_count_locked(void)
{
    int count = 0;

    for (int i = 0; i < g_num_containers; i++) {
        if (g_containers[i].state == STATE_RUNNING ||
            g_containers[i].state == STATE_STARTING)
            count++;
    }

    return count;
}

static int running_container_count(void)
{
    int count;

    pthread_mutex_lock(&g_meta_lock);
    count = running_container_count_locked();
    pthread_mutex_unlock(&g_meta_lock);
    return count;
}

static void join_container_loggers(Container *container)
{
    if (container->producers_joined)
        return;

    for (int i = 0; i < 2; i++) {
        if (container->producer_started[i]) {
            pthread_join(container->producer_tids[i], NULL);
            container->producer_started[i] = 0;
        }
    }

    container->producers_joined = 1;
}

static void classify_container_exit(Container *container, int status)
{
    if (WIFEXITED(status)) {
        container->exit_code = WEXITSTATUS(status);
        container->state = container->stop_requested ? STATE_STOPPED : STATE_EXITED;
        return;
    }

    if (WIFSIGNALED(status)) {
        int sig_num = WTERMSIG(status);

        container->exit_code = 128 + sig_num;
        if (container->stop_requested)
            container->state = STATE_STOPPED;
        else if (sig_num == SIGKILL)
            container->state = STATE_HARD_LIMIT_KILLED;
        else
            container->state = STATE_KILLED;
    }
}

static void *reaper_thread_fn(void *arg)
{
    (void)arg;

    while (1) {
        int status;
        pid_t pid = waitpid(-1, &status, 0);

        if (pid > 0) {
            Container *found = NULL;
            int run_fd = -1;
            char monitor_id[MAX_ID_LEN] = {0};

            pthread_mutex_lock(&g_meta_lock);
            for (int i = 0; i < g_num_containers; i++) {
                if (g_containers[i].pid != pid)
                    continue;

                found = &g_containers[i];
                classify_container_exit(found, status);
                run_fd = found->run_client_fd;
                found->run_client_fd = -1;
                copy_cstr(monitor_id, sizeof(monitor_id), found->id);
                break;
            }
            pthread_mutex_unlock(&g_meta_lock);

            if (found)
                join_container_loggers(found);

            if (run_fd >= 0) {
                char response[64];

                snprintf(response, sizeof(response), "EXIT %d\n", found ? found->exit_code : 1);
                (void)send_all(run_fd, response, strlen(response));
                close(run_fd);
            }

            if (monitor_id[0] != '\0')
                monitor_unregister(monitor_id, pid);

            continue;
        }

        if (pid < 0 && errno == EINTR)
            continue;

        if (pid < 0 && errno == ECHILD) {
            if (g_shutdown && running_container_count() == 0)
                break;
            usleep(100000);
            continue;
        }

        break;
    }

    return NULL;
}

static void sigchld_handler(int sig)
{
    (void)sig;
}

static void supervisor_signal_handler(int sig)
{
    (void)sig;
    g_shutdown = 1;
}

static void run_signal_handler(int sig)
{
    (void)sig;
    g_run_stop_requested = 1;
}

static int resolve_rootfs_path(const char *path, char *resolved, size_t resolved_size)
{
    char *real;

    real = realpath(path, NULL);
    if (!real)
        return -1;

    copy_cstr(resolved, resolved_size, real);
    free(real);
    return 0;
}

static int launch_container(const char *id, const char *rootfs,
                            const char *command,
                            unsigned long soft_mib, unsigned long hard_mib,
                            int nice_val, char *err_out, int run_client_fd)
{
    char resolved_rootfs[PATH_MAX];
    struct stat st;
    Container *container = NULL;
    CloneArgs *clone_args = NULL;
    char *stack = NULL;
    int slot = -1;

    if (!id || !rootfs || !command || !*id || !*rootfs || !*command) {
        snprintf(err_out, MAX_RSP_LEN, "ERROR invalid start request");
        return -1;
    }

    if (soft_mib == 0 || hard_mib == 0 || soft_mib >= hard_mib) {
        snprintf(err_out, MAX_RSP_LEN, "ERROR soft limit must be > 0 and less than hard limit");
        return -1;
    }

    if (resolve_rootfs_path(rootfs, resolved_rootfs, sizeof(resolved_rootfs)) != 0) {
        snprintf(err_out, MAX_RSP_LEN, "ERROR invalid rootfs '%s': %s", rootfs, strerror(errno));
        return -1;
    }

    if (stat(resolved_rootfs, &st) != 0 || !S_ISDIR(st.st_mode)) {
        snprintf(err_out, MAX_RSP_LEN, "ERROR rootfs '%s' is not a directory", resolved_rootfs);
        return -1;
    }

    if (g_base_rootfs[0] != '\0' && strcmp(resolved_rootfs, g_base_rootfs) == 0) {
        snprintf(err_out, MAX_RSP_LEN, "ERROR container rootfs must be a writable copy, not the supervisor base rootfs");
        return -1;
    }

    pthread_mutex_lock(&g_meta_lock);

    for (int i = 0; i < g_num_containers; i++) {
        Container *existing = &g_containers[i];

        if (strcmp(existing->id, id) == 0) {
            if (existing->state == STATE_RUNNING || existing->state == STATE_STARTING) {
                pthread_mutex_unlock(&g_meta_lock);
                snprintf(err_out, MAX_RSP_LEN, "ERROR container '%s' already running", id);
                return -1;
            }
            slot = i;
        }

        if ((existing->state == STATE_RUNNING || existing->state == STATE_STARTING) &&
            strcmp(existing->rootfs, resolved_rootfs) == 0) {
            pthread_mutex_unlock(&g_meta_lock);
            snprintf(err_out, MAX_RSP_LEN,
                     "ERROR rootfs '%.256s' is already in use by running container '%.63s'",
                     resolved_rootfs, existing->id);
            return -1;
        }
    }

    if (slot < 0) {
        if (g_num_containers >= MAX_CONTAINERS) {
            pthread_mutex_unlock(&g_meta_lock);
            snprintf(err_out, MAX_RSP_LEN, "ERROR max containers reached");
            return -1;
        }
        slot = g_num_containers++;
    }

    container = &g_containers[slot];
    memset(container, 0, sizeof(*container));
    copy_cstr(container->id, sizeof(container->id), id);
    copy_cstr(container->rootfs, sizeof(container->rootfs), resolved_rootfs);
    copy_cstr(container->command, sizeof(container->command), command);
    container->soft_mib = soft_mib;
    container->hard_mib = hard_mib;
    container->nice_val = nice_val;
    container->state = STATE_STARTING;
    container->start_time = time(NULL);
    container->run_client_fd = run_client_fd;
    snprintf(container->log_path, sizeof(container->log_path), "%s/%s.log", LOG_DIR, id);

    FILE *log_file = fopen(container->log_path, "w");
    if (!log_file) {
        pthread_mutex_unlock(&g_meta_lock);
        snprintf(err_out, MAX_RSP_LEN, "ERROR opening log file '%s': %s",
                 container->log_path, strerror(errno));
        return -1;
    }
    fclose(log_file);

    if (pipe(container->pipe_stdout) != 0) {
        pthread_mutex_unlock(&g_meta_lock);
        snprintf(err_out, MAX_RSP_LEN, "ERROR pipe creation failed: %s", strerror(errno));
        return -1;
    }
    if (pipe(container->pipe_stderr) != 0) {
        close(container->pipe_stdout[0]);
        close(container->pipe_stdout[1]);
        pthread_mutex_unlock(&g_meta_lock);
        snprintf(err_out, MAX_RSP_LEN, "ERROR pipe creation failed: %s", strerror(errno));
        return -1;
    }

    set_cloexec(container->pipe_stdout[0]);
    set_cloexec(container->pipe_stderr[0]);

    clone_args = calloc(1, sizeof(*clone_args));
    stack = malloc(CLONE_STACK_SIZE);
    if (!clone_args || !stack) {
        close(container->pipe_stdout[0]);
        close(container->pipe_stdout[1]);
        close(container->pipe_stderr[0]);
        close(container->pipe_stderr[1]);
        free(clone_args);
        free(stack);
        pthread_mutex_unlock(&g_meta_lock);
        snprintf(err_out, MAX_RSP_LEN, "ERROR memory allocation failed");
        return -1;
    }

    copy_cstr(clone_args->id, sizeof(clone_args->id), id);
    copy_cstr(clone_args->rootfs, sizeof(clone_args->rootfs), resolved_rootfs);
    copy_cstr(clone_args->command, sizeof(clone_args->command), command);
    clone_args->nice_val = nice_val;
    clone_args->stdout_fd = container->pipe_stdout[1];
    clone_args->stderr_fd = container->pipe_stderr[1];

    container->pid = clone(container_fn, stack + CLONE_STACK_SIZE,
                           CLONE_NEWNS | CLONE_NEWPID | CLONE_NEWUTS | SIGCHLD,
                           clone_args);

    free(stack);
    free(clone_args);

    if (container->pid < 0) {
        close(container->pipe_stdout[0]);
        close(container->pipe_stdout[1]);
        close(container->pipe_stderr[0]);
        close(container->pipe_stderr[1]);
        pthread_mutex_unlock(&g_meta_lock);
        snprintf(err_out, MAX_RSP_LEN, "ERROR clone failed: %s", strerror(errno));
        return -1;
    }

    close(container->pipe_stdout[1]);
    close(container->pipe_stderr[1]);

    for (int i = 0; i < 2; i++) {
        ProducerArg *producer = calloc(1, sizeof(*producer));
        int fd = (i == 0) ? container->pipe_stdout[0] : container->pipe_stderr[0];

        if (!producer) {
            pthread_mutex_unlock(&g_meta_lock);
            snprintf(err_out, MAX_RSP_LEN, "ERROR memory allocation failed");
            return -1;
        }

        producer->fd = fd;
        copy_cstr(producer->id, sizeof(producer->id), id);

        if (pthread_create(&container->producer_tids[i], NULL, producer_thread_fn, producer) != 0) {
            (void)kill(container->pid, SIGKILL);
            close(container->pipe_stdout[0]);
            close(container->pipe_stderr[0]);
            for (int j = 0; j < i; j++) {
                if (container->producer_started[j]) {
                    pthread_join(container->producer_tids[j], NULL);
                    container->producer_started[j] = 0;
                }
            }
            free(producer);
            pthread_mutex_unlock(&g_meta_lock);
            snprintf(err_out, MAX_RSP_LEN, "ERROR producer thread creation failed");
            return -1;
        }

        container->producer_started[i] = 1;
    }

    container->state = STATE_RUNNING;
    pthread_mutex_unlock(&g_meta_lock);

    monitor_register(id, container->pid, soft_mib, hard_mib);
    return container->pid;
}

static void handle_start_request(const char *id, const char *rootfs,
                                 const char *command,
                                 unsigned long soft_mib, unsigned long hard_mib,
                                 int nice_val, char *response, int run_client_fd)
{
    char err[MAX_RSP_LEN] = {0};
    int pid = launch_container(id, rootfs, command, soft_mib, hard_mib,
                               nice_val, err, run_client_fd);

    if (pid < 0) {
        copy_cstr(response, MAX_RSP_LEN, err);
    } else if (run_client_fd >= 0) {
        copy_cstr(response, MAX_RSP_LEN, "__RUN_PENDING__");
    } else {
        snprintf(response, MAX_RSP_LEN, "Started %s PID %d", id, pid);
    }
}

static void handle_ps(char *response)
{
    char buf[MAX_RSP_LEN];
    int off = 0;

    off += snprintf(buf + off, sizeof(buf) - off,
                    "%-12s %-8s %-18s %-6s %-6s %-8s %-8s %-8s %s\n",
                    "ID", "PID", "STATE", "EXIT", "NICE", "SOFT", "HARD", "START", "ROOTFS");

    pthread_mutex_lock(&g_meta_lock);
    for (int i = 0; i < g_num_containers; i++) {
        Container *container = &g_containers[i];
        struct tm tm_start;
        char start_ts[16];

        if (container->state == STATE_UNUSED)
            continue;

        localtime_r(&container->start_time, &tm_start);
        strftime(start_ts, sizeof(start_ts), "%H:%M:%S", &tm_start);

        off += snprintf(buf + off, sizeof(buf) - off,
                        "%-12s %-8d %-18s %-6d %-6d %-8lu %-8lu %-8s %s\n",
                        container->id, container->pid, state_str(container->state),
                        container->exit_code, container->nice_val,
                        container->soft_mib, container->hard_mib,
                        start_ts, container->rootfs);
        if (off >= (int)sizeof(buf) - 256)
            break;
    }
    pthread_mutex_unlock(&g_meta_lock);

    copy_cstr(response, MAX_RSP_LEN, buf);
}

static void handle_logs(const char *id, char *response)
{
    char path[PATH_MAX];
    FILE *log_file;
    size_t total = 0;

    snprintf(path, sizeof(path), "%s/%s.log", LOG_DIR, id);

    log_file = fopen(path, "r");
    if (!log_file) {
        snprintf(response, MAX_RSP_LEN, "No logs for '%s'", id);
        return;
    }

    while (total < MAX_RSP_LEN - 1) {
        size_t n = fread(response + total, 1, MAX_RSP_LEN - 1 - total, log_file);
        total += n;
        if (n == 0)
            break;
    }
    response[total] = '\0';
    fclose(log_file);

    if (total == 0)
        copy_cstr(response, MAX_RSP_LEN, "(empty)");
}

static void handle_stop(const char *id, char *response)
{
    pid_t pid = -1;

    pthread_mutex_lock(&g_meta_lock);
    for (int i = 0; i < g_num_containers; i++) {
        Container *container = &g_containers[i];

        if (strcmp(container->id, id) != 0)
            continue;
        if (container->state != STATE_RUNNING && container->state != STATE_STARTING)
            continue;

        container->stop_requested = 1;
        pid = container->pid;
        break;
    }
    pthread_mutex_unlock(&g_meta_lock);

    if (pid < 0) {
        snprintf(response, MAX_RSP_LEN, "Container '%s' not found", id);
        return;
    }

    (void)kill(pid, SIGTERM);
    for (int i = 0; i < 10; i++) {
        if (kill(pid, 0) != 0 && errno == ESRCH)
            break;
        usleep(100000);
    }

    if (kill(pid, 0) == 0)
        (void)kill(pid, SIGKILL);

    snprintf(response, MAX_RSP_LEN, "Stop requested for %s", id);
}

static void request_stop_for_all_running_containers(void)
{
    pthread_mutex_lock(&g_meta_lock);
    for (int i = 0; i < g_num_containers; i++) {
        if (g_containers[i].state == STATE_RUNNING || g_containers[i].state == STATE_STARTING) {
            g_containers[i].stop_requested = 1;
            (void)kill(g_containers[i].pid, SIGTERM);
        }
    }
    pthread_mutex_unlock(&g_meta_lock);

    usleep(250000);

    pthread_mutex_lock(&g_meta_lock);
    for (int i = 0; i < g_num_containers; i++) {
        if (g_containers[i].state == STATE_RUNNING || g_containers[i].state == STATE_STARTING)
            (void)kill(g_containers[i].pid, SIGKILL);
    }
    pthread_mutex_unlock(&g_meta_lock);
}

static int parse_start_request(char **saveptr,
                               char **id, char **rootfs, char **soft,
                               char **hard, char **nice, char **command)
{
    *id = strtok_r(NULL, "\t", saveptr);
    *rootfs = strtok_r(NULL, "\t", saveptr);
    *soft = strtok_r(NULL, "\t", saveptr);
    *hard = strtok_r(NULL, "\t", saveptr);
    *nice = strtok_r(NULL, "\t", saveptr);
    *command = strtok_r(NULL, "", saveptr);

    return *id && *rootfs && *soft && *hard && *nice && *command;
}

static void run_supervisor(const char *base_rootfs)
{
    int srv_fd = -1;
    struct sockaddr_un addr;
    struct sigaction sa;

    if (resolve_rootfs_path(base_rootfs, g_base_rootfs, sizeof(g_base_rootfs)) != 0)
        copy_cstr(g_base_rootfs, sizeof(g_base_rootfs), base_rootfs);

    mkdir(LOG_DIR, 0755);
    log_buf_init(&g_log_buf);

    if (pthread_create(&g_consumer_tid, NULL, consumer_thread_fn, NULL) != 0) {
        fprintf(stderr, "failed to start log consumer\n");
        return;
    }
    if (pthread_create(&g_reaper_tid, NULL, reaper_thread_fn, NULL) != 0) {
        fprintf(stderr, "failed to start reaper thread\n");
        log_buf_finish(&g_log_buf);
        pthread_join(g_consumer_tid, NULL);
        return;
    }

    g_monitor_fd = open("/dev/" DEVICE_NAME, O_RDWR);
    if (g_monitor_fd < 0)
        fprintf(stderr, "Warning: kernel monitor not available\n");
    else
        set_cloexec(g_monitor_fd);

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigchld_handler;
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = supervisor_signal_handler;
    sa.sa_flags = SA_RESTART;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    unlink(SOCKET_PATH);
    srv_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (srv_fd < 0) {
        perror("socket");
        g_shutdown = 1;
    }
    set_cloexec(srv_fd);

    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    copy_cstr(addr.sun_path, sizeof(addr.sun_path), SOCKET_PATH);

    if (!g_shutdown && bind(srv_fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        perror("bind");
        g_shutdown = 1;
    }
    if (!g_shutdown && listen(srv_fd, 16) != 0) {
        perror("listen");
        g_shutdown = 1;
    }

    if (!g_shutdown) {
        printf("[engine] Supervisor started. Socket: %s\n", SOCKET_PATH);
        fflush(stdout);
    }

    while (!g_shutdown) {
        struct pollfd pfd;
        int client;
        char cmd_buf[MAX_CMD_LEN];
        ssize_t nread;
        char response[MAX_RSP_LEN];
        char *verb;
        char *saveptr = NULL;
        int keep_fd = 0;

        memset(&pfd, 0, sizeof(pfd));
        pfd.fd = srv_fd;
        pfd.events = POLLIN;

        if (poll(&pfd, 1, 1000) <= 0)
            continue;

        client = accept(srv_fd, NULL, NULL);
        if (client < 0)
            continue;
        set_cloexec(client);

        memset(cmd_buf, 0, sizeof(cmd_buf));
        nread = read(client, cmd_buf, sizeof(cmd_buf) - 1);
        if (nread <= 0) {
            close(client);
            continue;
        }

        cmd_buf[strcspn(cmd_buf, "\n")] = '\0';
        memset(response, 0, sizeof(response));

        verb = strtok_r(cmd_buf, "\t", &saveptr);
        if (!verb) {
            copy_cstr(response, sizeof(response), "ERROR empty request");
        } else if (strcmp(verb, "PS") == 0) {
            handle_ps(response);
        } else if (strcmp(verb, "LOGS") == 0) {
            char *id = strtok_r(NULL, "\t", &saveptr);

            if (!id)
                copy_cstr(response, sizeof(response), "ERROR missing container id");
            else
                handle_logs(id, response);
        } else if (strcmp(verb, "STOP") == 0) {
            char *id = strtok_r(NULL, "\t", &saveptr);

            if (!id)
                copy_cstr(response, sizeof(response), "ERROR missing container id");
            else
                handle_stop(id, response);
        } else if (strcmp(verb, "START") == 0 || strcmp(verb, "RUN") == 0) {
            char *id;
            char *rootfs;
            char *soft;
            char *hard;
            char *nice;
            char *command;

            if (!parse_start_request(&saveptr, &id, &rootfs, &soft, &hard, &nice, &command)) {
                copy_cstr(response, sizeof(response), "ERROR malformed start request");
            } else {
                handle_start_request(id, rootfs, command,
                                     strtoul(soft, NULL, 10),
                                     strtoul(hard, NULL, 10),
                                     atoi(nice),
                                     response,
                                     strcmp(verb, "RUN") == 0 ? client : -1);
                if (strcmp(response, "__RUN_PENDING__") == 0)
                    keep_fd = 1;
            }
        } else {
            copy_cstr(response, sizeof(response), "ERROR unknown command");
        }

        if (!keep_fd) {
            (void)send_all(client, response, strlen(response));
            (void)send_all(client, "\n", 1);
            close(client);
        }
    }

    printf("[engine] Shutting down...\n");
    request_stop_for_all_running_containers();
    pthread_join(g_reaper_tid, NULL);
    log_buf_finish(&g_log_buf);
    pthread_join(g_consumer_tid, NULL);

    if (g_monitor_fd >= 0)
        close(g_monitor_fd);
    if (srv_fd >= 0)
        close(srv_fd);
    unlink(SOCKET_PATH);
    printf("[engine] Supervisor exited.\n");
}

static int connect_to_supervisor(void)
{
    int fd;
    struct sockaddr_un addr;

    fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;

    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    copy_cstr(addr.sun_path, sizeof(addr.sun_path), SOCKET_PATH);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }

    return fd;
}

static int send_simple_request(const char *request)
{
    int fd = connect_to_supervisor();
    char response[MAX_RSP_LEN * 2];
    ssize_t total = 0;

    if (fd < 0) {
        fprintf(stderr, "Cannot connect to supervisor. Is it running?\n");
        return 1;
    }

    if (send_all(fd, request, strlen(request)) != 0 || send_all(fd, "\n", 1) != 0) {
        close(fd);
        return 1;
    }

    while (total < (ssize_t)sizeof(response) - 1) {
        ssize_t n = read(fd, response + total, sizeof(response) - 1 - (size_t)total);

        if (n < 0) {
            if (errno == EINTR)
                continue;
            close(fd);
            return 1;
        }
        if (n == 0)
            break;
        total += n;
    }

    response[total] = '\0';
    if (total > 0)
        printf("%s", response);

    close(fd);
    return 0;
}

static void send_stop_request_for_run(const char *id)
{
    char request[MAX_CMD_LEN + MAX_ID_LEN];

    snprintf(request, sizeof(request), "STOP\t%s", id);
    (void)send_simple_request(request);
}

static int send_run_request(const char *request, const char *id)
{
    int fd;
    struct sigaction sa;
    struct sigaction old_int;
    struct sigaction old_term;
    char response[MAX_RSP_LEN * 2];
    ssize_t total = 0;
    int forwarded_stop = 0;

    fd = connect_to_supervisor();
    if (fd < 0) {
        fprintf(stderr, "Cannot connect to supervisor. Is it running?\n");
        return 1;
    }

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = run_signal_handler;
    sigaction(SIGINT, &sa, &old_int);
    sigaction(SIGTERM, &sa, &old_term);

    g_run_stop_requested = 0;
    copy_cstr(g_run_container_id, sizeof(g_run_container_id), id);

    if (send_all(fd, request, strlen(request)) != 0 || send_all(fd, "\n", 1) != 0) {
        close(fd);
        sigaction(SIGINT, &old_int, NULL);
        sigaction(SIGTERM, &old_term, NULL);
        return 1;
    }

    while (total < (ssize_t)sizeof(response) - 1) {
        struct pollfd pfd;
        int poll_rc;

        pfd.fd = fd;
        pfd.events = POLLIN | POLLHUP;
        pfd.revents = 0;

        poll_rc = poll(&pfd, 1, 200);
        if (poll_rc < 0) {
            if (errno == EINTR)
                continue;
            break;
        }

        if (g_run_stop_requested && !forwarded_stop) {
            send_stop_request_for_run(g_run_container_id);
            forwarded_stop = 1;
        }

        if (poll_rc == 0)
            continue;

        if (pfd.revents & (POLLIN | POLLHUP)) {
            ssize_t n = read(fd, response + total, sizeof(response) - 1 - (size_t)total);

            if (n < 0) {
                if (errno == EINTR)
                    continue;
                break;
            }
            if (n == 0)
                break;
            total += n;
        }
    }

    response[total] = '\0';
    close(fd);
    sigaction(SIGINT, &old_int, NULL);
    sigaction(SIGTERM, &old_term, NULL);

    if (strncmp(response, "EXIT ", 5) == 0)
        return atoi(response + 5);

    if (total > 0)
        printf("%s", response);
    return 1;
}

static void print_usage(void)
{
    printf("Usage:\n");
    printf("  engine supervisor <base-rootfs>\n");
    printf("  engine start <id> <rootfs> <cmd> [--soft-mib N] [--hard-mib N] [--nice N]\n");
    printf("  engine run <id> <rootfs> <cmd> [--soft-mib N] [--hard-mib N] [--nice N]\n");
    printf("  engine ps\n");
    printf("  engine logs <id>\n");
    printf("  engine stop <id>\n");
}

static int parse_optional_flags(int argc, char *argv[],
                                unsigned long *soft_mib,
                                unsigned long *hard_mib,
                                int *nice_val)
{
    *soft_mib = DEFAULT_SOFT_MIB;
    *hard_mib = DEFAULT_HARD_MIB;
    *nice_val = 0;

    for (int i = 5; i < argc; i++) {
        if (strcmp(argv[i], "--soft-mib") == 0 && i + 1 < argc) {
            *soft_mib = strtoul(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--hard-mib") == 0 && i + 1 < argc) {
            *hard_mib = strtoul(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--nice") == 0 && i + 1 < argc) {
            *nice_val = atoi(argv[++i]);
        } else {
            fprintf(stderr, "Unknown or incomplete flag: %s\n", argv[i]);
            return -1;
        }
    }

    if (*soft_mib == 0 || *hard_mib == 0 || *soft_mib >= *hard_mib) {
        fprintf(stderr, "soft limit must be > 0 and less than hard limit\n");
        return -1;
    }

    return 0;
}

int main(int argc, char *argv[])
{
    if (argc < 2) {
        print_usage();
        return 1;
    }

    if (strcmp(argv[1], "supervisor") == 0) {
        if (argc < 3) {
            print_usage();
            return 1;
        }
        run_supervisor(argv[2]);
        return 0;
    }

    if (strcmp(argv[1], "ps") == 0)
        return send_simple_request("PS");

    if (strcmp(argv[1], "logs") == 0) {
        char request[MAX_CMD_LEN];

        if (argc < 3) {
            print_usage();
            return 1;
        }
        snprintf(request, sizeof(request), "LOGS\t%s", argv[2]);
        return send_simple_request(request);
    }

    if (strcmp(argv[1], "stop") == 0) {
        char request[MAX_CMD_LEN];

        if (argc < 3) {
            print_usage();
            return 1;
        }
        snprintf(request, sizeof(request), "STOP\t%s", argv[2]);
        return send_simple_request(request);
    }

    if (strcmp(argv[1], "start") == 0 || strcmp(argv[1], "run") == 0) {
        char request[MAX_CMD_LEN * 2];
        unsigned long soft_mib;
        unsigned long hard_mib;
        int nice_val;

        if (argc < 5) {
            print_usage();
            return 1;
        }
        if (parse_optional_flags(argc, argv, &soft_mib, &hard_mib, &nice_val) != 0)
            return 1;

        snprintf(request, sizeof(request), "%s\t%s\t%s\t%lu\t%lu\t%d\t%s",
                 strcmp(argv[1], "run") == 0 ? "RUN" : "START",
                 argv[2], argv[3], soft_mib, hard_mib, nice_val, argv[4]);

        if (strcmp(argv[1], "run") == 0)
            return send_run_request(request, argv[2]);
        return send_simple_request(request);
    }

    print_usage();
    return 1;
}
