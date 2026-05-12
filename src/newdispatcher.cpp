#include <iostream>
#include <string>
#include <unistd.h>    // fork, execvp, pipe, dup2, getpid
#include <sys/types.h> // pid_t
#include <sys/wait.h>  // waitpid
#include <fcntl.h>     // open flags
#include <sys/stat.h>  // mkfifo, file permissions
#include <cstdlib>     // exit, atoi
#include <cstring>     // strerror, memset
#include <cerrno>      // errno
#include <csignal>
#include <sys/mman.h>
#include <semaphore.h> // sem_open, sem_unlink
#include <time.h>      // clock_gettime

#define EXIT_SUCCESS_CODE 0
#define EXIT_BAD_ARGS 10
#define EXIT_IPC_FAIL 20
#define EXIT_CHILD_FAIL 30
#define EXIT_IO_ERROR 40
#define EXIT_SIGINT 130
#define EXIT_SIGTERM 143

// Shared-memory layout must match processor.cpp / reporter.c exactly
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
    DeviceEntry entries[MAX_DEVICES];
};

using namespace std;
int finished_children = 0;
volatile sig_atomic_t shutdownRequested = 0;
volatile sig_atomic_t shutdown_signal = 0;
volatile sig_atomic_t childFinished = 0;
volatile sig_atomic_t reportReady = 0;
int countChildFinished = 0;
bool childfailexit = false;
int exit_code = 0;

// IPC names/paths — taken from argv, set before cleanup() can be called
const char *SHM_NAME = nullptr;
const char *SEM_NAME = nullptr;
const char *PATH = nullptr;

// SHM_SIZE matches the shared struct used by processor and reporter
const size_t SHM_SIZE = sizeof(SharedResult);

int shm_fd = -1;
void *shm_ptr = MAP_FAILED;

void handle_sigint(int signal_number)
{
    shutdownRequested = true;
    shutdown_signal = SIGINT;
}
void handle_sigterm(int signal_number)
{
    shutdownRequested = true;
    shutdown_signal = SIGTERM;
}
void handle_sigchild(int signal_number)
{
    childFinished = true;
}
// ADDED: reporter sends SIGUSR1 when output files are written
void handle_sigusr1(int signal_number)
{
    reportReady = true;
}

void cleanup()
{
    if (PATH)
        unlink(PATH);
    if (shm_ptr != MAP_FAILED)
        munmap(shm_ptr, SHM_SIZE);
    if (shm_fd >= 0)
    {
        close(shm_fd);
        shm_fd = -1;
    }
    if (SHM_NAME)
        shm_unlink(SHM_NAME);
    if (SEM_NAME)
        sem_unlink(SEM_NAME);
};

static void redirect_child_logs(const char *log_path)
{
    int log_fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (log_fd < 0)
        return;
    dup2(log_fd, STDOUT_FILENO);
    dup2(log_fd, STDERR_FILENO);
    close(log_fd);
}

static double now_sec()
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

int main(int argc, char *argv[])
{

    if (argc != 6)
    {
        cerr << "Usage: " << argv[0]
             << " <input_dir> <output_dir> <N_threads> <fifo_path> <shm_name>" << endl;
        exit(EXIT_BAD_ARGS);
    }

    string input_directory = argv[1];
    string output_directory = argv[2];
    int workerThreads = atoi(argv[3]);
    int queueSize = workerThreads * 2; // sensible Q default
    PATH = argv[4];
    SHM_NAME = argv[5];

    // Derive semaphore name from shm name so all children agree on it
    string sem_name_str = string(SHM_NAME) + "_sem";
    SEM_NAME = sem_name_str.c_str();

    if (workerThreads <= 0)
    {
        cerr << "N_threads must be positive" << endl;
        exit(EXIT_BAD_ARGS);
    }

    mkdir("logs", 0755); // create log directory (ignore EEXIST)

    // FIFO creation
    if (mkfifo(PATH, 0666) == -1)
    {
        if (errno != EEXIST)
        {
            cerr << "Creation failed" << endl;
            exit(EXIT_IPC_FAIL);
        }
    }

    shm_fd = shm_open(SHM_NAME, O_CREAT | O_RDWR, 0666);
    if (shm_fd == -1)
    {
        cerr << "shm_open failed: " << strerror(errno) << endl;
        exit(EXIT_IPC_FAIL);
    }

    if (ftruncate(shm_fd, SHM_SIZE) == -1)
    {
        cerr << "ftruncate failed: " << strerror(errno) << endl;
        exit(EXIT_IPC_FAIL);
    }

    // Map into address space
    shm_ptr = mmap(NULL, SHM_SIZE, PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (shm_ptr == MAP_FAILED)
    {
        cerr << "mmap failed: " << strerror(errno) << endl;
        exit(EXIT_IPC_FAIL);
    }

    // ADDED: create named semaphore (processor will sem_post; reporter will sem_wait)
    sem_t *named_sem = sem_open(SEM_NAME, O_CREAT | O_EXCL, 0666, 0);
    if (named_sem == SEM_FAILED)
    {
        if (errno == EEXIST)
        {
            sem_unlink(SEM_NAME);
            named_sem = sem_open(SEM_NAME, O_CREAT | O_EXCL, 0666, 0);
        }
        if (named_sem == SEM_FAILED)
        {
            cerr << "sem_open failed: " << strerror(errno) << endl;
            cleanup();
            exit(EXIT_IPC_FAIL);
        }
    }
    sem_close(named_sem); // dispatcher doesn't use it; processor/reporter do

    signal(SIGINT, handle_sigint);
    signal(SIGTERM, handle_sigterm);
    signal(SIGCHLD, handle_sigchild);
    signal(SIGUSR1, handle_sigusr1); // ADDED

    // Logic if one of the signals happened before sigsuspend
    sigset_t block_mask;
    sigemptyset(&block_mask); // Set all signals to Unblock

    // block the signals we want (so they don't get lost by the time we use sigsuspend())
    sigaddset(&block_mask, SIGINT);
    sigaddset(&block_mask, SIGTERM);
    sigaddset(&block_mask, SIGCHLD);
    sigaddset(&block_mask, SIGUSR1); // ADDED

    // If signals arrive before the suspend call it holds them and doesn't throw them away
    sigprocmask(SIG_BLOCK, &block_mask, NULL);

    //----------------------------------------------------------------------------//

    // Mask for sigsuspend()
    sigset_t wait_mask;
    sigfillset(&wait_mask); // Set all signals to block

    // Unblock these signals inside sigsuspend
    sigdelset(&wait_mask, SIGINT);
    sigdelset(&wait_mask, SIGTERM);
    sigdelset(&wait_mask, SIGCHLD);
    sigdelset(&wait_mask, SIGUSR1); // ADDED

    // Per-child start times for runtime summary
    double t_ingester = now_sec();
    double t_processor = now_sec();
    double t_reporter = now_sec();

    pid_t ingesterPid = fork();
    if (ingesterPid == 0)
    {
        char log_path[256];
        snprintf(log_path, sizeof(log_path), "logs/ingester_%d.log", getpid());
        redirect_child_logs(log_path);
        char *argument_list[] = {
            (char *)"./ingester",
            (char *)input_directory.c_str(),
            (char *)PATH,
            NULL};
        execvp("./ingester", argument_list);
        _exit(EXIT_IPC_FAIL);
    }
    t_ingester = now_sec();

    // Processor: ./processor <fifo_path> <shm_name> <sem_name> <N> <Q>
    pid_t processorPid = fork();
    if (processorPid == 0)
    {
        char log_path[256];
        snprintf(log_path, sizeof(log_path), "logs/processor_%d.log", getpid());
        redirect_child_logs(log_path); // ADDED
        char N_str[16], Q_str[16];
        snprintf(N_str, sizeof(N_str), "%d", workerThreads);
        snprintf(Q_str, sizeof(Q_str), "%d", queueSize);
        char *argument_list[] = {
            (char *)"./processor",
            (char *)PATH,
            (char *)SHM_NAME,
            (char *)SEM_NAME,
            N_str,
            Q_str,
            NULL};
        execvp("./processor", argument_list);
        _exit(EXIT_IPC_FAIL);
    }
    t_processor = now_sec();

    // Reporter: ./reporter <shm_name> <sem_name> <output_dir>
    pid_t reporterPid = fork();
    if (reporterPid == 0)
    {
        char log_path[256];
        snprintf(log_path, sizeof(log_path), "logs/reporter_%d.log", getpid());
        redirect_child_logs(log_path);
        char *argument_list[] = {
            (char *)"./reporter",
            (char *)SHM_NAME,
            (char *)SEM_NAME,
            (char *)output_directory.c_str(),
            NULL};
        execvp("./reporter", argument_list);
        _exit(EXIT_IPC_FAIL);
    }
    t_reporter = now_sec();

    // Per-child exit status and finish times for summary
    int ingester_status = 0, processor_status = 0, reporter_status = 0;
    double end_ingester = 0, end_processor = 0, end_reporter = 0;

    while (true)
    {
        sigsuspend(&wait_mask);
        int status = 0;
        if (shutdownRequested)
        {
            if (shutdown_signal == SIGINT)
                exit_code = 130;
            else if (shutdown_signal == SIGTERM)
                exit_code = 143;
            kill(ingesterPid, SIGTERM);
            kill(processorPid, SIGTERM);
            kill(reporterPid, SIGTERM);

            break;
        }

        if (reportReady)
        {
            reportReady = 0;
            cerr << "[dispatcher] SIGUSR1 received — reporter output files are ready" << endl;
        }
        int status2;
        pid_t reaped;
        double t = now_sec();
        while ((reaped = waitpid(-1, &status2, WNOHANG)) > 0)
        {
            // ADDED: record per-child exit status and finish time by matching PID
            int child_exit = WIFEXITED(status2)     ? WEXITSTATUS(status2)
                             : WIFSIGNALED(status2) ? -(int)WTERMSIG(status2)
                                                    : 0;
            if (reaped == ingesterPid)
            {
                ingester_status = child_exit;
                end_ingester = t;
            }
            if (reaped == processorPid)
            {
                processor_status = child_exit;
                end_processor = t;
            }
            if (reaped == reporterPid)
            {
                reporter_status = child_exit;
                end_reporter = t;
            }

            if (WIFSIGNALED(status2) || (WIFEXITED(status2) && WEXITSTATUS(status2) != 0))
            {
                childfailexit = true;
            }
            countChildFinished++;
        }
        if (childfailexit)
        {
            kill(ingesterPid, SIGTERM);
            kill(processorPid, SIGTERM);
            kill(reporterPid, SIGTERM);
            exit_code = EXIT_CHILD_FAIL;
            break;
        }
        if (countChildFinished == 3)
        {
            break;
        }
    }
    while (waitpid(-1, NULL, 0) > 0)
        ;

    cerr << "\n[dispatcher] Pipeline Summary:" << endl;
    cerr << "  ingester   PID=" << ingesterPid << "  exit=" << ingester_status
         << "  runtime=" << (end_ingester > 0 ? end_ingester - t_ingester : 0.0) << "s" << endl;
    cerr << "  processor  PID=" << processorPid << "  exit=" << processor_status
         << "  runtime=" << (end_processor > 0 ? end_processor - t_processor : 0.0) << "s" << endl;
    cerr << "  reporter   PID=" << reporterPid << "  exit=" << reporter_status
         << "  runtime=" << (end_reporter > 0 ? end_reporter - t_reporter : 0.0) << "s" << endl;

    cleanup();
    exit(exit_code);
    return 0;
}
