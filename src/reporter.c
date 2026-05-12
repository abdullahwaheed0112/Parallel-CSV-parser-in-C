
#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <signal.h>
#include <unistd.h>
#include <fcntl.h>
#include <semaphore.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>

/* ── shared-memory layout (must match processor.cpp exactly) ── */

#define MAX_DEVICES 512
#define DEVICE_ID_LEN 64

struct DeviceEntry
{
        char device_id[DEVICE_ID_LEN];
        double sum;
        long reading_count;
        double average;
        long anomaly_count;
};

struct SharedResult
{
        int num_devices;
        struct DeviceEntry entries[MAX_DEVICES];
};

int main(int argc, char *argv[])
{
        if (argc != 4)
        {
                fprintf(stderr,
                        "Usage: %s <shm_name> <sem_name> <output_dir>\n", argv[0]);
                return 10;
        }

        const char *shm_name = argv[1];
        const char *sem_name = argv[2];
        const char *out_dir = argv[3];

        fprintf(stderr,
                "[reporter PID=%d PPID=%d] starting — shm='%s' sem='%s' out='%s'\n",
                getpid(), getppid(), shm_name, sem_name, out_dir);

        sem_t *sem = sem_open(sem_name, 0);
        if (sem == SEM_FAILED)
        {
                fprintf(stderr, "[reporter PID=%d] sem_open('%s'): %s\n",
                        getpid(), sem_name, strerror(errno));
                return 20;
        }
        fprintf(stderr, "[reporter PID=%d] semaphore opened, waiting for processor...\n",
                getpid());

        while (sem_wait(sem) != 0)
        {
                if (errno == EINTR)
                        continue;
                fprintf(stderr, "[reporter PID=%d] sem_wait: %s\n",
                        getpid(), strerror(errno));
                sem_close(sem);
                return 20;
        }
        sem_close(sem);
        fprintf(stderr, "[reporter PID=%d] semaphore acquired — processor done\n",
                getpid());

        int shm_fd = shm_open(shm_name, O_RDONLY, 0666);
        if (shm_fd < 0)
        {
                fprintf(stderr, "[reporter PID=%d] shm_open('%s'): %s\n",
                        getpid(), shm_name, strerror(errno));
                return 20;
        }

        const struct SharedResult *shm =
            (const struct SharedResult *)mmap(NULL, sizeof(struct SharedResult),
                                              PROT_READ, MAP_SHARED, shm_fd, 0);
        close(shm_fd);
        if (shm == MAP_FAILED)
        {
                fprintf(stderr, "[reporter PID=%d] mmap: %s\n",
                        getpid(), strerror(errno));
                return 20;
        }

        int num_devices = shm->num_devices;
        fprintf(stderr, "[reporter PID=%d] %d device(s) read from shared memory\n",
                getpid(), num_devices);

        char txt_path[4096];
        char csv_path[4096];
        snprintf(txt_path, sizeof(txt_path), "%s/report.txt", out_dir);
        snprintf(csv_path, sizeof(csv_path), "%s/report.csv", out_dir);

        int saved_stdout = dup(STDOUT_FILENO);
        if (saved_stdout < 0)
        {
                fprintf(stderr, "[reporter PID=%d] dup(stdout): %s\n",
                        getpid(), strerror(errno));
                munmap((void *)shm, sizeof(struct SharedResult));
                return 40;
        }

        /* (b) Open the report file for writing */
        int txt_fd = open(txt_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (txt_fd < 0)
        {
                fprintf(stderr, "[reporter PID=%d] open('%s'): %s\n",
                        getpid(), txt_path, strerror(errno));
                close(saved_stdout);
                munmap((void *)shm, sizeof(struct SharedResult));
                return 40;
        }

        /* (c) Redirect fd 1 → report file */
        if (dup2(txt_fd, STDOUT_FILENO) < 0)
        {
                fprintf(stderr, "[reporter PID=%d] dup2: %s\n",
                        getpid(), strerror(errno));
                close(txt_fd);
                close(saved_stdout);
                munmap((void *)shm, sizeof(struct SharedResult));
                return 40;
        }

        /* (d) Release the now-redundant extra fd */
        close(txt_fd);

        /* (e) Write human-readable report via printf() — goes to the file */
        {
                time_t now = time(NULL);
                char ts[64];
                strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S UTC", gmtime(&now));

                printf("=============================================================\n");
                printf("  IoT Sensor Pipeline — Aggregation Report\n");
                printf("  Generated : %s\n", ts);
                printf("  Devices   : %d\n", num_devices);
                printf("=============================================================\n\n");

                printf("%-24s  %10s  %12s  %10s  %12s\n",
                       "Device ID", "Readings", "Sum", "Average", "Anomalies");
                printf("%-24s  %10s  %12s  %10s  %12s\n",
                       "------------------------", "----------",
                       "------------", "----------", "------------");

                for (int i = 0; i < num_devices; i++)
                {
                        const struct DeviceEntry *e = &shm->entries[i];
                        printf("%-24s  %10ld  %12.4f  %10.4f  %12ld\n",
                               e->device_id,
                               e->reading_count,
                               e->sum,
                               e->average,
                               e->anomaly_count);
                }

                printf("\n=============================================================\n");
                printf("  End of report\n");
                printf("=============================================================\n");
        }

        fflush(stdout);

        if (dup2(saved_stdout, STDOUT_FILENO) < 0)
        {
                fprintf(stderr, "[reporter PID=%d] dup2 restore: %s\n",
                        getpid(), strerror(errno));
                close(saved_stdout);
                munmap((void *)shm, sizeof(struct SharedResult));
                return 40;
        }

        close(saved_stdout);

        fprintf(stderr, "[reporter PID=%d] report.txt written to '%s'\n",
                getpid(), txt_path);

        /* ── 6. Write report.csv (machine-readable) ── */
        FILE *csv = fopen(csv_path, "w");
        if (!csv)
        {
                fprintf(stderr, "[reporter PID=%d] fopen('%s'): %s\n",
                        getpid(), csv_path, strerror(errno));
                munmap((void *)shm, sizeof(struct SharedResult));
                return 40;
        }

        /* CSV header */
        fprintf(csv, "device_id,reading_count,sum,average,anomaly_count\n");

        for (int i = 0; i < num_devices; i++)
        {
                const struct DeviceEntry *e = &shm->entries[i];
                fprintf(csv, "%s,%ld,%.6f,%.6f,%ld\n",
                        e->device_id,
                        e->reading_count,
                        e->sum,
                        e->average,
                        e->anomaly_count);
        }

        fclose(csv);
        fprintf(stderr, "[reporter PID=%d] report.csv written to '%s'\n",
                getpid(), csv_path);

        munmap((void *)shm, sizeof(struct SharedResult));

                pid_t dispatcher_pid = getppid();
        fprintf(stderr,
                "[reporter PID=%d] sending SIGUSR1 to dispatcher PID=%d\n",
                getpid(), dispatcher_pid);

        if (kill(dispatcher_pid, SIGUSR1) != 0)
        {
                fprintf(stderr, "[reporter PID=%d] kill(SIGUSR1): %s\n",
                        getpid(), strerror(errno));
                return 40;
        }

        fprintf(stderr, "[reporter PID=%d] done — exiting with status 0\n", getpid());
        return 0;
}
