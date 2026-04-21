/*
 * monitor.c - Multi-container memory monitor (Linux kernel module)
 */

#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/fs.h>
#include <linux/kernel.h>
#include <linux/list.h>
#include <linux/mm.h>
#include <linux/module.h>
#include <linux/mutex.h>
#include <linux/pid.h>
#include <linux/sched/signal.h>
#include <linux/slab.h>
#include <linux/uaccess.h>
#include <linux/version.h>
#include <linux/workqueue.h>

#include "monitor_ioctl.h"

#define DEVICE_NAME        "container_monitor"
#define CHECK_INTERVAL_SEC 1

struct monitored_container {
    char container_id[64];
    pid_t pid;
    unsigned long soft_limit_bytes;
    unsigned long hard_limit_bytes;
    int soft_warned;
    struct list_head list;
};

static LIST_HEAD(g_container_list);
static DEFINE_MUTEX(g_list_lock);
static struct delayed_work monitor_work;
static dev_t dev_num;
static struct cdev c_dev;
static struct class *cl;

static long get_rss_bytes(pid_t pid)
{
    struct task_struct *task;
    struct mm_struct *mm;
    long rss_pages = 0;

    rcu_read_lock();
    task = pid_task(find_vpid(pid), PIDTYPE_PID);
    if (!task) {
        rcu_read_unlock();
        return -1;
    }
    get_task_struct(task);
    rcu_read_unlock();

    mm = get_task_mm(task);
    if (mm) {
        rss_pages = get_mm_rss(mm);
        mmput(mm);
    }
    put_task_struct(task);

    return rss_pages * PAGE_SIZE;
}

static void log_soft_limit_event(const char *container_id,
                                 pid_t pid,
                                 unsigned long limit_bytes,
                                 long rss_bytes)
{
    pr_warn("[container_monitor] SOFT LIMIT container=%s pid=%d rss=%ld limit=%lu\n",
            container_id, pid, rss_bytes, limit_bytes);
}

static void kill_process(const char *container_id,
                         pid_t pid,
                         unsigned long limit_bytes,
                         long rss_bytes)
{
    struct task_struct *task = NULL;

    rcu_read_lock();
    task = pid_task(find_vpid(pid), PIDTYPE_PID);
    if (task)
        get_task_struct(task);
    rcu_read_unlock();

    if (task) {
        send_sig(SIGKILL, task, 1);
        put_task_struct(task);
    }

    pr_warn("[container_monitor] HARD LIMIT container=%s pid=%d rss=%ld limit=%lu - KILLED\n",
            container_id, pid, rss_bytes, limit_bytes);
}

static void monitor_work_fn(struct work_struct *work)
{
    struct monitored_container *entry;
    struct monitored_container *tmp;

    (void)work;

    mutex_lock(&g_list_lock);
    list_for_each_entry_safe(entry, tmp, &g_container_list, list) {
        long rss = get_rss_bytes(entry->pid);

        if (rss < 0) {
            pr_info("[container_monitor] container=%s pid=%d exited, removing\n",
                    entry->container_id, entry->pid);
            list_del(&entry->list);
            kfree(entry);
            continue;
        }

        if ((unsigned long)rss >= entry->hard_limit_bytes) {
            kill_process(entry->container_id, entry->pid,
                         entry->hard_limit_bytes, rss);
            list_del(&entry->list);
            kfree(entry);
            continue;
        }

        if (!entry->soft_warned && (unsigned long)rss >= entry->soft_limit_bytes) {
            log_soft_limit_event(entry->container_id, entry->pid,
                                 entry->soft_limit_bytes, rss);
            entry->soft_warned = 1;
        }
    }
    mutex_unlock(&g_list_lock);

    schedule_delayed_work(&monitor_work, CHECK_INTERVAL_SEC * HZ);
}

static long monitor_ioctl(struct file *file, unsigned int cmd, unsigned long arg)
{
    struct monitor_request req;

    (void)file;

    if (cmd != MONITOR_REGISTER && cmd != MONITOR_UNREGISTER)
        return -EINVAL;

    if (copy_from_user(&req, (struct monitor_request __user *)arg, sizeof(req)))
        return -EFAULT;

    if (cmd == MONITOR_REGISTER) {
        struct monitored_container *entry;
        struct monitored_container *existing;

        if (req.pid <= 0 || req.soft_limit_bytes == 0 || req.hard_limit_bytes == 0)
            return -EINVAL;
        if (req.soft_limit_bytes >= req.hard_limit_bytes)
            return -EINVAL;

        entry = kzalloc(sizeof(*entry), GFP_KERNEL);
        if (!entry)
            return -ENOMEM;

        strscpy(entry->container_id, req.container_id, sizeof(entry->container_id));
        entry->pid = req.pid;
        entry->soft_limit_bytes = req.soft_limit_bytes;
        entry->hard_limit_bytes = req.hard_limit_bytes;

        mutex_lock(&g_list_lock);
        list_for_each_entry(existing, &g_container_list, list) {
            if (existing->pid == req.pid) {
                mutex_unlock(&g_list_lock);
                kfree(entry);
                return -EEXIST;
            }
        }
        list_add_tail(&entry->list, &g_container_list);
        mutex_unlock(&g_list_lock);

        pr_info("[container_monitor] registered container=%s pid=%d soft=%lu hard=%lu\n",
                entry->container_id, entry->pid,
                entry->soft_limit_bytes, entry->hard_limit_bytes);
        return 0;
    }

    mutex_lock(&g_list_lock);
    {
        struct monitored_container *entry;
        struct monitored_container *tmp;

        list_for_each_entry_safe(entry, tmp, &g_container_list, list) {
            if (entry->pid == req.pid &&
                strncmp(entry->container_id, req.container_id,
                        sizeof(entry->container_id)) == 0) {
                list_del(&entry->list);
                kfree(entry);
                mutex_unlock(&g_list_lock);
                pr_info("[container_monitor] unregistered container=%s pid=%d\n",
                        req.container_id, req.pid);
                return 0;
            }
        }
    }
    mutex_unlock(&g_list_lock);

    return -ENOENT;
}

static struct file_operations fops = {
    .owner = THIS_MODULE,
    .unlocked_ioctl = monitor_ioctl,
};

static int __init monitor_init(void)
{
    if (alloc_chrdev_region(&dev_num, 0, 1, DEVICE_NAME) < 0)
        return -1;

#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
    cl = class_create(DEVICE_NAME);
#else
    cl = class_create(THIS_MODULE, DEVICE_NAME);
#endif
    if (IS_ERR(cl)) {
        unregister_chrdev_region(dev_num, 1);
        return PTR_ERR(cl);
    }

    if (IS_ERR(device_create(cl, NULL, dev_num, NULL, DEVICE_NAME))) {
        class_destroy(cl);
        unregister_chrdev_region(dev_num, 1);
        return -1;
    }

    cdev_init(&c_dev, &fops);
    if (cdev_add(&c_dev, dev_num, 1) < 0) {
        device_destroy(cl, dev_num);
        class_destroy(cl);
        unregister_chrdev_region(dev_num, 1);
        return -1;
    }

    INIT_DELAYED_WORK(&monitor_work, monitor_work_fn);
    schedule_delayed_work(&monitor_work, CHECK_INTERVAL_SEC * HZ);

    pr_info("[container_monitor] module loaded. Device: /dev/%s\n", DEVICE_NAME);
    return 0;
}

static void __exit monitor_exit(void)
{
    struct monitored_container *entry;
    struct monitored_container *tmp;

    cancel_delayed_work_sync(&monitor_work);

    mutex_lock(&g_list_lock);
    list_for_each_entry_safe(entry, tmp, &g_container_list, list) {
        list_del(&entry->list);
        kfree(entry);
    }
    mutex_unlock(&g_list_lock);

    cdev_del(&c_dev);
    device_destroy(cl, dev_num);
    class_destroy(cl);
    unregister_chrdev_region(dev_num, 1);

    pr_info("[container_monitor] module unloaded cleanly\n");
}

module_init(monitor_init);
module_exit(monitor_exit);

MODULE_LICENSE("GPL");
MODULE_DESCRIPTION("Supervised multi-container memory monitor");
