# Assignment 5: Real-Time DAG Multiprocessor Scheduling & Parallel Programming

## Objective 

In Assignment 4, you evaluated uniprocessor real-time task sets (Rate-Monotonic and Earliest-Deadline-First) and MLFQ schedulers. In **Assignment 5**, you will transition from multiprocessor real-time DAG scheduling models (Topic 4) to multicore parallel programming and thread synchronization (Topic 5).

## Part 1: Real-Time DAG Analysis & Federated Scheduling Bounds

Consider a multi-threaded real-time application task $\tau_1 = (G_1, D_1, T_1)$ executing on a multiprocessor system with deadline $D_1 = 15\text{ ms}$ and period $T_1 = 20\text{ ms}$. The intra-task dependencies are modeled as a Directed Acyclic Graph $G_1 = (V_1, E_1)$ with 7 sub-task nodes ($v_1$ through $v_7$) and execution costs $c(v)$ specified below:

* **Sub-task Costs:** 
  * $c(v_1) = 3\text{ ms}$ (Start/Ingestion node)
  * $c(v_2) = 4\text{ ms}$, $c(v_3) = 6\text{ ms}$, $c(v_4) = 5\text{ ms}$ (Parallel Processing Stage)
  * $c(v_5) = 3\text{ ms}$, $c(v_6) = 4\text{ ms}$ (Intermediate Aggregation Stage)
  * $c(v_7) = 2\text{ ms}$ (Final Sink Node)
* **Directed Dependency Edges $E_1$:**
  * $v_1 \to v_2$, $v_1 \to v_3$, $v_1 \to v_4$
  * $v_2 \to v_5$, $v_3 \to v_5$, $v_3 \to v_6$, $v_4 \to v_6$
  * $v_5 \to v_7$, $v_6 \to v_7$

**Requirements:**
1. **Total Work ($C_1$):** Calculate the total workload $C_1 = \sum_{v \in V_1} c(v)$.
2. **Critical Path Length ($L_1$):** Identify all paths from root node $v_1$ to sink node $v_7$. Compute the length of the critical path $L_1$ (the longest path duration through the DAG).
3. **Feasibility Validation:** Verify whether $L_1 \le D_1$. Explain why $L_1 \le D_1$ is a necessary condition for real-time deadline satisfaction regardless of the number of available cores.
4. Check if $\tau_1$ is a high-workload task ($C_1 / D_1 > 1$). Calculate the minimum number of dedicated cores $m_1$ required under the Federated Scheduling framework:
   $m_1 = \left\lceil \frac{C_1 - L_1}{D_1 - L_1} \right\rceil$
5. Using the dedicated core count $m_1$, assume $S = 20\%$ ($0.20$) of a parallel execution pipeline consists of strictly serial operations (e.g., initial DAG setup, mutex lock acquisition, and single-thread I/O). Compute the theoretical speedup using Amdahl's Law for $N = m_1$ cores $\text{Speedup} \le \frac{1}{S + \frac{1 - S}{N}}$. Compute the asymptotic speedup limit as $N \to \infty$. Explain why adding infinite cores cannot overcome the bottleneck imposed by $S$.

## Part 2: Multithreaded Parallel Programming & Synchronization

###### Task 2.1: Data Race Detection & Barrier Synchronization Code Review
Examine the following pseudo-code snippet intended to compute parallel minimum and maximum values over an array `arr` across $T = 4$ threads:

```c
// Shared Global Variables
int global_min = 999999;
int global_max = -999999;
int arr[1000000];

void* worker_thread(void* arg) {
    int thread_id = *(int*)arg;
    int chunk_size = 1000000 / 4;
    int start = thread_id * chunk_size;
    int end = start + chunk_size;

    // Parallel search phase
    for (int i = start; i < end; i++) {
        // Line 14-15: Direct updates to shared global variables
        if (arr[i] < global_min) global_min = arr[i]; 
        if (arr[i] > global_max) global_max = arr[i]; 
    }
    return NULL;
}
```

**Requirements:**
1. **Identify Parallelism Bugs:** Explain why Lines 14 and 15 contain a **Data Race**. Describe a specific execution sequence where two threads executing concurrently produce an incorrect `global_min` or `global_max`.
2. **Synchronization Fix:** Rewrite the pseudo-code using **Private Variables** for local thread min/max and apply either explicit **Barrier Synchronization** or a **Mutex/Critical Section** for the final reduction step.

###### Task 2.2: Hands-On Multithreaded Array Reduction Program
Implement a multithreaded array processing application in C (Pthreads / OpenMP), C++ (`std::thread`), Python (`multiprocessing`), or Java (`Thread` / `ExecutorService`):

1. **Synthetic Data Initialization:** Populate an array of $N = 1,000,000$ integers with uniform random values between $1$ and $10^9$.
2. **Parallel Reduction:** Divide the array across $T$ worker threads. Each thread finds the local minimum and maximum within its designated chunk.
3. **Thread Synchronization:** Synchronize partial results into global minimum and maximum variables using proper thread synchronization (lock/mutex, barrier, or atomic reduction).
4. **Empirical Performance Benchmarking:** Measure the execution time (in milliseconds) of the reduction phase for $T \in \{1, 2, 4, 8\}$ threads. Calculate the empirical speedup $S(T) = \frac{\text{Time}(1)}{\text{Time}(T)}$.

--------------------------------------------------------------------------------

#### Expected Output Format

Your submission must include a formatted comparative benchmarking table (printed by your program or included in your report):

##### Parallel Array Reduction Benchmarking Summary ($N = 1,000,000$ elements)
| Threads ($T$) | Execution Time (ms) | Measured Speedup $S(T)$ | Theoretical Amdahl Speedup ($S=5\%$) | Parallel Efficiency ($S(T)/T$) |
| ------------- | ------------------- | ----------------------- | ------------------------------------ | ------------------------------ |
| 1 (Baseline)  | ...                 | 1.00x                   | 1.00x                                | 100%                           |
| 2 Threads     | ...                 | ...                     | ...                                  | ...                            |
| 4 Threads     | ...                 | ...                     | ...                                  | ...                            |
| 8 Threads     | ...                 | ...                     | ...                                  | ...                            |

--------------------------------------------------------------------------------

#### Written Reflection Questions

1. **DAG Allocation vs. Real Thread Scheduling:** In Task 1.1, Federated Scheduling assigned $m_1$ dedicated cores to task $\tau_1$. Why is dedicated core allocation critical for high-workload real-time DAG tasks ($C_1/D_1 > 1$), and how does it prevent inter-task interference?
2. **Amdahl's Law vs. Empirical Scaling:** Compare your measured speedup on $T = 4$ and $T = 8$ threads against theoretical predictions. What overheads (e.g., thread creation cost, synchronization latency, cache line bouncing, or memory bandwidth limitations) account for differences between ideal and measured speedup?
3. **Synchronization Primitives:** Distinguish between a **Private Variable** and a **Shared Variable**. Explain how using local thread variables combined with barrier synchronization eliminates data races while minimizing locking contention.

--------------------------------------------------------------------------------

#### Deliverables & Submission Guidelines
1. **Source Code:** Well-documented multithreaded program source code (`main.c`, `main.cpp`, `main.py`, or `Main.java`) with compilation/execution instructions.
2. **Report:** Formatted PDF or Markdown report containing:
   * Step-by-step mathematical work for the DAG analysis (Task 1.1) and Amdahl's Law calculations (Task 1.2).
   * Data race identification and corrected code block (Task 2.1).
   * Benchmark summary table and performance discussion (Task 2.2).
   * Complete answers to the 3 Written Reflection Questions.
