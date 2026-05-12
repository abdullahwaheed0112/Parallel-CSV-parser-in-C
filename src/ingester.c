#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <signal.h>
#include <unistd.h>
#include <fcntl.h>
#include <dirent.h>
#include <sys/types.h>
#include <sys/stat.h>

#define CHUNK_DATA_SIZE 65536
#define MAX_CSV_FILES   256

struct ChunkHeader {
    int chunk_id;
    int byte_count;
    int source_file_id;
};

static volatile sig_atomic_t g_shutdown = 0;
static volatile sig_atomic_t g_stats_requested = 0;

static int g_files_processed = 0;
static int g_chunks_sent = 0;
static long g_bytes_sent = 0;

static void handle_signal(int sig) {
    if (sig == SIGTERM || sig == SIGINT)
        g_shutdown = 1;
    else if (sig == SIGUSR1)
        g_stats_requested = 1;
}

static void install_signals(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);

    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGUSR1, &sa, NULL);
}

static void dump_stats(void) {
    fprintf(stderr,
            "[ingester PID=%d PPID=%d] STATUS — "
            "files=%d  chunks=%d  bytes=%ld\n",
            getpid(), getppid(),
            g_files_processed, g_chunks_sent, g_bytes_sent);
}

static int scan_csv_files(const char *dir_path, char *out_paths[], int max_files) {
    DIR *dp = opendir(dir_path);
    if (!dp) {
        fprintf(stderr, "[ingester PID=%d] cannot open directory '%s': %s\n",
                getpid(), dir_path, strerror(errno));
        return -1;
    }

    int count = 0;
    struct dirent *entry;
    while ((entry = readdir(dp)) != NULL && count < max_files) {
        const char *name = entry->d_name;
        size_t len = strlen(name);
        if (len < 5) continue;
        if (strcmp(name + len - 4, ".csv") != 0) continue;

        size_t path_len = strlen(dir_path) + 1 + len + 1;
        char *full = malloc(path_len);
        if (!full) { closedir(dp); return -1; }
        snprintf(full, path_len, "%s/%s", dir_path, name);
        out_paths[count++] = full;
    }

    closedir(dp);// ADDED: per-child summary
    return count;
}

static int write_all(int fd, const void *buf, size_t len) {
    const char *ptr = (const char *)buf;
    size_t rem = len;
    while (rem > 0) {
        if (g_shutdown) return -1;
        ssize_t w = write(fd, ptr, rem);
        if (w < 0) {
            if (errno == EINTR) {
                if (g_shutdown) return -1;
                continue;
            }
            perror("write");
            return -1;
        }
        ptr += w;
        rem -= (size_t)w;
    }
    return 0;
}

static int send_chunk(int fifo_fd, int chunk_id, int byte_count, int source_file_id,
                      const char *data) {
    struct ChunkHeader hdr;
    hdr.chunk_id = chunk_id;
    hdr.byte_count = byte_count;
    hdr.source_file_id = source_file_id;

    if (write_all(fifo_fd, &hdr, sizeof(hdr)) != 0)
        return -1;
    if (byte_count > 0 && data != NULL) {
        if (write_all(fifo_fd, data, (size_t)byte_count) != 0)
            return -1;
    }
    return 0;
}

static ssize_t find_last_newline(const char *buf, size_t len) {
    for (ssize_t i = (ssize_t)len - 1; i >= 0; i--) {
        if (buf[i] == '\n') return i;
    }
    return -1;
}

static int ingest_file(int fifo_fd, const char *path, int file_id, int *chunk_counter) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) {
        fprintf(stderr, "[ingester PID=%d] cannot open '%s': %s\n",
                getpid(), path, strerror(errno));
        return -1;
    }

    fprintf(stderr, "[ingester PID=%d] processing '%s' (file_id=%d)\n",
            getpid(), path, file_id);

    char read_buf[CHUNK_DATA_SIZE];
    char leftover[CHUNK_DATA_SIZE];
    size_t leftover_len = 0;

    while (!g_shutdown) {
        if (g_stats_requested) {
            g_stats_requested = 0;
            dump_stats();
        }

        size_t space = CHUNK_DATA_SIZE - leftover_len;
        ssize_t nr = read(fd, read_buf, space);

        if (nr < 0) {
            if (errno == EINTR) continue;
            perror("read");
            close(fd);
            return -1;
        }

        if (nr == 0) {
            if (leftover_len > 0) {
                if (send_chunk(fifo_fd, (*chunk_counter)++, (int)leftover_len,
                               file_id, leftover) != 0) {
                    close(fd);
                    return -1;
                }
                g_chunks_sent++;
                g_bytes_sent += (long)leftover_len;
                leftover_len = 0;
            }
            break;
        }

        char combined[2 * CHUNK_DATA_SIZE];
        size_t combined_len = leftover_len + (size_t)nr;
        memcpy(combined, leftover, leftover_len);
        memcpy(combined + leftover_len, read_buf, (size_t)nr);

        ssize_t last_nl = find_last_newline(combined, combined_len);

        if (last_nl < 0) {
            memcpy(leftover, combined, combined_len);
            leftover_len = combined_len;
            continue;
        }

        size_t send_len = (size_t)(last_nl + 1);
        if (send_chunk(fifo_fd, (*chunk_counter)++, (int)send_len,
                       file_id, combined) != 0) {
            close(fd);
            return -1;
        }
        g_chunks_sent++;
        g_bytes_sent += (long)send_len;

        leftover_len = combined_len - send_len;
        if (leftover_len > 0)
            memcpy(leftover, combined + send_len, leftover_len);
    }

    close(fd);
    return 0;
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <input_dir> <fifo_path>\n", argv[0]);
        return 10;
    }

    const char *input_dir = argv[1];
    const char *fifo_path = argv[2];

    fprintf(stderr, "[ingester PID=%d PPID=%d] starting — dir='%s' fifo='%s'\n",
            getpid(), getppid(), input_dir, fifo_path);

    install_signals();

    char *csv_paths[MAX_CSV_FILES];
    int csv_count = scan_csv_files(input_dir, csv_paths, MAX_CSV_FILES);
    if (csv_count <= 0) {
        fprintf(stderr, "[ingester PID=%d] no CSV files found\n", getpid());
        return 40;
    }

    fprintf(stderr, "[ingester PID=%d] found %d CSV file(s)\n", getpid(), csv_count);

    int fifo_fd = open(fifo_path, O_WRONLY);
    if (fifo_fd < 0) {
        fprintf(stderr, "[ingester PID=%d] cannot open FIFO '%s': %s\n",
                getpid(), fifo_path, strerror(errno));
        for (int i = 0; i < csv_count; i++) free(csv_paths[i]);
        return 40;
    }

    fprintf(stderr, "[ingester PID=%d] FIFO connected\n", getpid());

    int chunk_counter = 0;

    for (int i = 0; i < csv_count && !g_shutdown; i++) {
        if (ingest_file(fifo_fd, csv_paths[i], i, &chunk_counter) != 0) {
            fprintf(stderr, "[ingester PID=%d] failed on '%s', skipping\n",
                    getpid(), csv_paths[i]);
        }
        g_files_processed++;
    }

    fprintf(stderr, "[ingester PID=%d] sending EOF sentinel\n", getpid());
    send_chunk(fifo_fd, chunk_counter, -1, 0, NULL);

    close(fifo_fd);
    for (int i = 0; i < csv_count; i++) free(csv_paths[i]);

    fprintf(stderr, "[ingester PID=%d] done — files=%d chunks=%d bytes=%ld\n",
            getpid(), g_files_processed, g_chunks_sent, g_bytes_sent);

    return g_shutdown ? 143 : 0;
}
