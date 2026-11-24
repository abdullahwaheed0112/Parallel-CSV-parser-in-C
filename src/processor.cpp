
// furry's part
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cerrno>

#include <pthread.h>
#include <semaphore.h>
#include <fcntl.h>
#include <unistd.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>

// all the consts

#define MAX_CHUNK_DATA 65536 // 64 KB would be the max CSV data per  each chunk that will be used
#define MAX_DEVICES 512      // maximum amount of unique device IDs we will track
#define DEVICE_ID_LEN 64     // max characters in a device_id string

// all the structs
//  STRUCTS

// struct for chunks infro that will be received from ingester
struct ChunkHeader
{
    int chunk_id;
    int byte_count; // -1 here will be means that it's EOF  chunk
    int source_file_id;
};

// single item in the bounded queue wil have this :
struct Chunk
{
    ChunkHeader header;
    char data[MAX_CHUNK_DATA];
    bool is_poison; // when poision is true one worker will exit so the other can take place
};

// single entry in the device table would have this info:
struct DeviceEntry
{
    char device_id[DEVICE_ID_LEN];
    double sum;         // this will be the sum of all readings
    long reading_count; // how many readings have been  so far
    double average;     // this will be  sum / reading_count
    long anomaly_count; // readings where value > 2 * average  ( basically our outliers ( jesa
    // mujhy smjh aya hai))
};

// shared memory for the rporter ahead  will have :
struct SharedResult
{
    int num_devices;
    DeviceEntry entries[MAX_DEVICES];
};

// all the global variabless
// making everything for my bounded queue :

static Chunk *g_queue = nullptr;
static int g_queue_size = 0;
static int g_head = 0; // the next write position in our queue
static int g_tail = 0; // next read position

static pthread_mutex_t g_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
static sem_t g_sem_empty; // free slots  (init = Q)
static sem_t g_sem_full;  // filled slots (init = 0)

// this is the table of aggregation :
static DeviceEntry g_agg_table[MAX_DEVICES];
static int g_agg_count = 0; // device count
static pthread_mutex_t g_agg_mutex = PTHREAD_MUTEX_INITIALIZER;

// all the variables and arugements for our proccerr cpp
static const char *g_fifo_path = nullptr;
static const char *g_shm_name = nullptr; // shared memory
static const char *g_sem_name = nullptr; // semaphore
static int g_N = 0;                      // workers

// shutdown flag
static volatile sig_atomic_t g_shutdown = 0;

// signal handlerr

static void handle_signal(int sig)
{
    if (sig == SIGTERM || sig == SIGINT)
    {
        fprintf(stderr,
                "[processor PID=%d PPID=%d] signal %d — shutting down\n",
                getpid(), getppid(), sig);
        g_shutdown = 1;
    }
    else if (sig == SIGUSR1)
    {
        // this will basically  send a progress report for all the stats in our aggregation table SIGUSR1
        fprintf(stderr,
                "[processor PID=%d PPID=%d] SIGUSR1 live stats: %d devices tracked\n",
                getpid(), getppid(), g_agg_count);
        for (int i = 0; i < g_agg_count; i++)
        {
            fprintf(stderr,
                    "  device=%-20s  readings=%ld  avg=%.3f  anomalies=%ld\n",
                    g_agg_table[i].device_id,
                    g_agg_table[i].reading_count,
                    g_agg_table[i].average,
                    g_agg_table[i].anomaly_count);
        }
    }
}

//   IoT logic for aggregation
// as required and given by maam
// the  moving average is  calculated and then updated incrementally:
//  new_avg = old_avg + (value - old_avg) / new_count
//  This way  by using the logic above we never store all readings just the running mean
//

//  the anomaly rule is like this :
//   value greather than  2 * average before the reading is added. will be anomaly .
//  (as on the  first reading that happens there is no previous average, so it
//   cannot have any anomaly).
//

//  CALLER must hold g_agg_mutex  like just simply lock the mutex before calling this function
// we dont want multiple threads writing at the same time

static void aggregate_iot(const char *device_id, double value)
{
    // simple search for the exisitng entry
    for (int i = 0; i < g_agg_count; i++)
    {
        if (strncmp(g_agg_table[i].device_id, device_id, DEVICE_ID_LEN) == 0)
        {

            DeviceEntry &e = g_agg_table[i];

            // Checking anomaly before updating average
            if (value > 2.0 * e.average)
            {
                e.anomaly_count++;
            }

            // the incremental mean update as required in IoT
            e.reading_count++;
            e.average = e.average + (value - e.average) / (double)e.reading_count;
            e.sum += value;

            return;
        }
    }

    // for a new device
    if (g_agg_count < MAX_DEVICES)
    {
        DeviceEntry &e = g_agg_table[g_agg_count];

        strncpy(e.device_id, device_id, DEVICE_ID_LEN - 1);
        e.device_id[DEVICE_ID_LEN - 1] = '\0';

        e.sum = value;
        e.reading_count = 1;
        e.average = value;   // first reading defines the initial average not the incremental
        e.anomaly_count = 0; // simply means first reading cannot be anomalous

        g_agg_count++;
    }
}

//  We only use column 0 (device_id) and column 2 (sensor_value)

static void parse_chunk(const Chunk &chunk)
{
    char buf[MAX_CHUNK_DATA + 1];
    int len = chunk.header.byte_count;
    if (len > MAX_CHUNK_DATA)
        len = MAX_CHUNK_DATA;
    memcpy(buf, chunk.data, (size_t)len);
    buf[len] = '\0';

    char *line_ctx = nullptr;
    char *line = strtok_r(buf, "\n", &line_ctx);

    while (line != nullptr)
    {

        if (line[0] == '\0' || line[0] == '\r')
        {
            line = strtok_r(nullptr, "\n", &line_ctx);
            continue;
        }

        char *col_ctx = nullptr;
        char *col0 = strtok_r(line, ",", &col_ctx);    // device_id
        char *col1 = strtok_r(nullptr, ",", &col_ctx); // timestamp (not needed)
        char *col2 = strtok_r(nullptr, ",", &col_ctx); // sensor_value

        if (col0 != nullptr && col2 != nullptr)
        {

            double value = atof(col2);

            pthread_mutex_lock(&g_agg_mutex);
            aggregate_iot(col0, value);
            pthread_mutex_unlock(&g_agg_mutex);
        }

        (void)col1;
        line = strtok_r(nullptr, "\n", &line_ctx);
    }
}

//
// our worker thread
//  it stays in a loop:
//    the sem_wait(sem_full) simply blocks until a chunk is ready
//   the sequencee is simple that -> lock mutex, dequeue chunk, unlock mutex
//    sem_post(sem_empty) freeing that queue slot
//   poison pill -> exit loop
//

static void *worker_thread(void *arg)
{
    int id = *((int *)arg);
    free(arg);

    fprintf(stderr, "[processor worker-%d PID=%d] started\n", id, getpid());

    while (true)
    {

        sem_wait(&g_sem_full); // block until something is in the queue

        pthread_mutex_lock(&g_queue_mutex);
        Chunk chunk = g_queue[g_tail];        // copy chunk out
        g_tail = (g_tail + 1) % g_queue_size; // move the tail forward
        pthread_mutex_unlock(&g_queue_mutex);

        sem_post(&g_sem_empty); // one slot is free again

        if (chunk.is_poison)
        {
            fprintf(stderr,
                    "[processor worker-%d PID=%d] poison pill — exiting\n",
                    id, getpid());
            break;
        }

        parse_chunk(chunk);

        fprintf(stderr,
                "[processor worker-%d PID=%d] processed chunk_id=%d\n",
                id, getpid(), chunk.header.chunk_id);
    }

    return nullptr;
}

//  READER THREAD

//  Reads raw chunks from the FIFO and puts them in queue.
//  it also sends N poison pills so every worker exits and new can come in their space.

struct ReaderArgs
{
    int fifo_fd;
    int N;
};

static void enqueue_poison_pill()
{
    Chunk poison;
    memset(&poison, 0, sizeof(poison));
    poison.is_poison = true;

    sem_wait(&g_sem_empty);
    pthread_mutex_lock(&g_queue_mutex);
    g_queue[g_head] = poison;
    g_head = (g_head + 1) % g_queue_size;
    pthread_mutex_unlock(&g_queue_mutex);
    sem_post(&g_sem_full);
}

// read() on a FIFO may return fewer bytes than asked for, so keep reading until len bytes arrived.
// Returns len on success, 0 if the FIFO closed before any byte, a smaller positive number if it closed
// mid-way, and -1 on error (errno is kept; EINTR is returned only when a shutdown was requested).
static ssize_t read_full(int fd, void *buf, size_t len)
{
    size_t done = 0;
    while (done < len)
    {
        ssize_t n = read(fd, (char *)buf + done, len - done);
        if (n == 0)
            break;
        if (n < 0)
        {
            if (errno == EINTR && !g_shutdown)
                continue;
            return -1;
        }
        done += (size_t)n;
    }
    return (ssize_t)done;
}

static void *reader_thread(void *arg)
{
    ReaderArgs *ra = (ReaderArgs *)arg;
    int fd = ra->fifo_fd;
    int N = ra->N;
    free(ra);

    fprintf(stderr,
            "[processor reader PID=%d] started, reading from FIFO\n", getpid());

    while (
        !g_shutdown)
    {

        // simple chunk header and its reading here
        ChunkHeader hdr;
        ssize_t n = read_full(fd, &hdr, sizeof(hdr));

        if (n == 0)
        {
            // FIFO write end closed by ingester
            fprintf(stderr,
                    "[processor reader PID=%d] FIFO closed by ingester\n", getpid());
            break;
        }
        if (n < 0)
        {
            if (errno == EINTR)
            {
                if (g_shutdown)
                    break;
                continue;
            }
            perror("read ChunkHeader");
            break;
        }

        if (n != (ssize_t)sizeof(hdr))
        {
            fprintf(stderr,
                    "[processor reader PID=%d] FIFO closed in the middle of a chunk header\n", getpid());
            break;
        }

        // eof
        if (hdr.byte_count == -1)
        {
            fprintf(stderr,
                    "[processor reader PID=%d] EOF sentinel received\n", getpid());
            break;
        }

        // reading the csv
        Chunk chunk;
        chunk.header = hdr;
        chunk.is_poison = false;

        int want = (hdr.byte_count <= MAX_CHUNK_DATA)
                       ? hdr.byte_count
                       : MAX_CHUNK_DATA;
        ssize_t got = read_full(fd, chunk.data, (size_t)want);
        if (got < 0)
        {
            perror("read chunk data");
            break;
        }
        if (got != (ssize_t)want)
        {
            fprintf(stderr,
                    "[processor reader PID=%d] FIFO closed after %d of %d chunk bytes; chunk dropped\n",
                    getpid(), (int)got, want);
            break;
        }
        chunk.header.byte_count = (int)got;

        // putting into queue
        sem_wait(&g_sem_empty); // wait for a free slot
        pthread_mutex_lock(&g_queue_mutex);
        g_queue[g_head] = chunk;
        g_head = (g_head + 1) % g_queue_size;
        pthread_mutex_unlock(&g_queue_mutex);
        sem_post(&g_sem_full); // slot is now full

        fprintf(stderr,
                "[processor reader PID=%d] enqueued chunk_id=%d (%d bytes)\n",
                getpid(), hdr.chunk_id, (int)got);
    }

    // Send one poison pill per worker so they all exit cleanly
    fprintf(stderr,
            "[processor reader PID=%d] sending %d poison pills\n", getpid(), N);
    for (int i = 0; i < N; i++)
        enqueue_poison_pill();

    return nullptr;
}

//  the RESULTS will be written TO  the SHARED MEMORY

static bool write_shared_memory()
{
    int fd = shm_open(g_shm_name, O_RDWR, 0666);
    if (fd < 0)
    {
        perror("shm_open");
        return false;
    }

    SharedResult *shm = (SharedResult *)mmap(
        nullptr, sizeof(SharedResult),
        PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (shm == MAP_FAILED)
    {
        perror("mmap");
        return false;
    }

    shm->num_devices = g_agg_count;
    for (int i = 0; i < g_agg_count; i++)
        shm->entries[i] = g_agg_table[i];

    munmap(shm, sizeof(SharedResult));

    fprintf(stderr,
            "[processor PID=%d] %d device records written to shared memory '%s'\n",
            getpid(), g_agg_count, g_shm_name);
    return true;
}

// main
int main(int argc, char *argv[])
{
    if (argc != 6)
    {
        fprintf(stderr,
                "Usage: %s <fifo_path> <shm_name> <sem_name> <N_threads> <Q_size>\n",
                argv[0]);
        return 10;
    }

    g_fifo_path = argv[1];
    g_shm_name = argv[2];
    g_sem_name = argv[3];
    g_N = atoi(argv[4]);
    g_queue_size = atoi(argv[5]);

    if (g_N <= 0 || g_queue_size <= 0)
    {
        fprintf(stderr, "[processor] N and Q must be positive integers\n");
        return 10;
    }

    fprintf(stderr,
            "[processor PID=%d PPID=%d] starting | N=%d Q=%d FIFO=%s SHM=%s SEM=%s\n",
            getpid(), getppid(), g_N, g_queue_size,
            g_fifo_path, g_shm_name, g_sem_name);

    // singal handlers
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, nullptr);
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGUSR1, &sa, nullptr);

    // allocating the bounded queue on heap
    g_queue = new Chunk[g_queue_size];
    if (!g_queue)
    {
        fprintf(stderr, "queue alloc failed\n");
        return 20;
    }

    // ─initializing the unnmaed sephamores
    if (sem_init(&g_sem_empty, 0, (unsigned)g_queue_size) != 0 ||
        sem_init(&g_sem_full, 0, 0) != 0)
    {
        perror("sem_init");
        delete[] g_queue;
        return 20;
    }

    // // fifo open
    fprintf(stderr,
            "[processor PID=%d] waiting to open FIFO '%s'...\n",
            getpid(), g_fifo_path);
    int fifo_fd = open(g_fifo_path, O_RDONLY);
    if (fifo_fd < 0)
    {
        perror("open FIFO");
        delete[] g_queue;
        return 40;
    }
    fprintf(stderr, "[processor PID=%d] FIFO open — pipeline active\n", getpid());

    // Creatibg  N workers  threads with help of pthread_attr_t
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_JOINABLE); // must be joinable  so we wait for it
    pthread_attr_setstacksize(&attr, 2 * 1024 * 1024);           // 2 MB stack per thread

    pthread_t *workers = (pthread_t *)malloc((size_t)g_N * sizeof(pthread_t));
    if (!workers)
    {
        fprintf(stderr, "[processor] failed to allocate workers array\n");
        delete[] g_queue;
        return 20;
    }
    for (int i = 0; i < g_N; i++)
    {
        int *id = (int *)malloc(sizeof(int));
        *id = i;
        if (pthread_create(&workers[i], &attr, worker_thread, id) != 0)
        {
            perror("pthread_create worker");
            free(id);
        }
    }
    pthread_attr_destroy(&attr);

    // creating the readeer thraead
    ReaderArgs *ra = (ReaderArgs *)malloc(sizeof(ReaderArgs));
    ra->fifo_fd = fifo_fd;
    ra->N = g_N;
    pthread_t reader;
    if (pthread_create(&reader, nullptr, reader_thread, ra) != 0)
    {
        perror("pthread_create reader");
        close(fifo_fd);
        delete[] g_queue;
        return 20;
    }

    // waiting for the  reader to finish (blocks until all chunks read + pills sent)
    pthread_join(reader, nullptr);
    fprintf(stderr, "[processor PID=%d] reader thread done\n", getpid());

    // wating for all workers to finish
    for (int i = 0; i < g_N; i++)
        pthread_join(workers[i], nullptr);
    free(workers);
    fprintf(stderr,
            "[processor PID=%d] all %d workers done\n", getpid(), g_N);

    // final summary :
    fprintf(stderr,
            "[processor PID=%d] ── IoT Results (%d devices) ──\n",
            getpid(), g_agg_count);
    for (int i = 0; i < g_agg_count; i++)
    {
        const DeviceEntry &e = g_agg_table[i];
        fprintf(stderr,
                "  %-24s  readings=%-6ld  avg=%.4f  anomalies=%ld\n",
                e.device_id, e.reading_count, e.average, e.anomaly_count);
    }

    // shared memory writing
    if (!write_shared_memory())
    {
        close(fifo_fd);
        delete[] g_queue;
        return 20;
    }

    /// telling the reporter that process is done it can continue now
    sem_t *named_sem = sem_open(g_sem_name, 0);
    if (named_sem == SEM_FAILED)
    {
        perror("sem_open");
        close(fifo_fd);
        delete[] g_queue;
        return 20;
    }
    sem_post(named_sem);
    sem_close(named_sem);
    fprintf(stderr,
            "[processor PID=%d] named semaphore '%s' posted — reporter notified\n",
            getpid(), g_sem_name);

    // destroying all resources
    close(fifo_fd);
    sem_destroy(&g_sem_empty);
    sem_destroy(&g_sem_full);
    pthread_mutex_destroy(&g_queue_mutex);
    pthread_mutex_destroy(&g_agg_mutex);
    delete[] g_queue;

    fprintf(stderr, "[processor PID=%d] exiting cleanly (status 0)\n", getpid());
    return 0;
}
