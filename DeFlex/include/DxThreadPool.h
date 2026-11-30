#pragma once
// ============================================================================
// DxThreadPool — one process-wide pool of persistent worker threads (10/25/26).
//
// Replaces per-call std::thread / std::async(launch::async) creation in the
// QP (qpParallelFor), the in-process transport (one task per shard per round)
// and BatchPathORAM::parallelFor.  Creating and destroying hundreds of
// thousands of threads per run made the kernel serialise on the mm lock
// (perf: >50% of CPU in osq_lock) and oversubscribed the vCPUs.
//
//  * submit(f)        -> std::future: run f on a worker (FIFO).
//  * parallelFor(n,f) -> f(0..n-1); the CALLER also executes items, so nested
//    use (a worker running a transport task that calls parallelFor) always
//    makes progress: the caller only ever waits for items that some thread
//    has already started.
//
// Work items are pure (same inputs -> same outputs) at every call site, so
// results, messages and RNG streams are unchanged; only scheduling changes.
// DEFLEX_POOL_THREADS = worker count (default: hardware concurrency).
// ============================================================================
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>
#if defined(__linux__)
#include <sched.h>
#endif

// CPUs this process may run on (10/27/26): the affinity mask on Linux, so a run
// under `taskset` (the vCPU-scaling experiment) sizes its pools to the CPUs it
// actually has.  Without a restriction this equals hardware_concurrency().
inline unsigned dxAvailableCpus() {
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(0, sizeof(set), &set) == 0) {
        const int n = CPU_COUNT(&set);
        if (n > 0) return unsigned(n);
    }
#endif
    return std::max(1u, std::thread::hardware_concurrency());
}

class DxThreadPool {
public:
    static DxThreadPool& global() {
        static DxThreadPool p([] {
            const char* e = std::getenv("DEFLEX_POOL_THREADS");
            const unsigned hw = dxAvailableCpus();
            return (e && *e) ? unsigned(std::max(1, std::atoi(e))) : hw;
        }());
        return p;
    }

    // A second, separate pool for background work (asynchronous ORAM
    // write-backs) so that it never queues ahead of foreground tasks.
    // DEFLEX_BG_THREADS = worker count (default: half the hardware threads).
    static DxThreadPool& background() {
        static DxThreadPool p([] {
            const char* e = std::getenv("DEFLEX_BG_THREADS");
            const unsigned hw = dxAvailableCpus();
            return (e && *e) ? unsigned(std::max(1, std::atoi(e))) : std::max(1u, hw / 2);
        }());
        return p;
    }

    explicit DxThreadPool(unsigned n) {
        for (unsigned i = 0; i < n; ++i) ws_.emplace_back([this] { loop(); });
    }
    ~DxThreadPool() {
        { std::lock_guard<std::mutex> g(mu_); stop_ = true; }
        cv_.notify_all();
        for (auto& t : ws_) t.join();
    }
    unsigned size() const { return unsigned(ws_.size()); }

    template <class F>
    auto submit(F&& f) -> std::future<decltype(f())> {
        using R = decltype(f());
        auto task = std::make_shared<std::packaged_task<R()>>(std::forward<F>(f));
        std::future<R> fut = task->get_future();
        push([task] { (*task)(); });
        return fut;
    }

    void parallelFor(size_t n, const std::function<void(size_t)>& f, unsigned max_threads = 0) {
        if (n == 0) return;
        unsigned helpers = std::min<size_t>(n - 1, size());
        if (max_threads) helpers = std::min<unsigned>(helpers, max_threads > 0 ? max_threads - 1 : 0);
        if (helpers == 0) { for (size_t i = 0; i < n; ++i) f(i); return; }
        struct Job {
            std::atomic<size_t> next{0}, done{0};
            size_t n = 0;
            const std::function<void(size_t)>* f = nullptr;
            std::mutex m; std::condition_variable cv;
            std::exception_ptr err;
        };
        auto job = std::make_shared<Job>();
        job->n = n; job->f = &f;
        auto work = [job] {
            for (size_t i; (i = job->next.fetch_add(1)) < job->n;) {
                try { (*job->f)(i); }
                catch (...) { std::lock_guard<std::mutex> g(job->m); if (!job->err) job->err = std::current_exception(); }
                if (job->done.fetch_add(1) + 1 == job->n) {
                    std::lock_guard<std::mutex> g(job->m);
                    job->cv.notify_all();
                }
            }
        };
        for (unsigned h = 0; h < helpers; ++h) push(work);
        work();                                           // caller helps
        {
            std::unique_lock<std::mutex> lk(job->m);
            job->cv.wait(lk, [&] { return job->done.load() == job->n; });
        }
        if (job->err) std::rethrow_exception(job->err);
        // helpers still queued find next >= n and return at once; `job` and
        // `f` are only touched for i < n, all of which have finished.
    }

private:
    std::vector<std::thread> ws_;
    std::deque<std::function<void()>> q_;
    std::mutex mu_;
    std::condition_variable cv_;
    bool stop_ = false;

    void push(std::function<void()> t) {
        { std::lock_guard<std::mutex> g(mu_); q_.push_back(std::move(t)); }
        cv_.notify_one();
    }
    void loop() {
        for (;;) {
            std::function<void()> t;
            {
                std::unique_lock<std::mutex> lk(mu_);
                cv_.wait(lk, [&] { return stop_ || !q_.empty(); });
                if (stop_ && q_.empty()) return;
                t = std::move(q_.front()); q_.pop_front();
            }
            t();
        }
    }
};
