# Assignment 5: Real-Time DAG Multiprocessor Scheduling & Parallel Programming

## Overview

This project implements both parts of Assignment 5 in one Java application. Part 1 analyzes the supplied real-time Directed Acyclic Graph (DAG), calculates its workload and critical path, evaluates the Federated Scheduling core bound, and applies Amdahl's Law. Part 2 performs a parallel minimum/maximum reduction over one million randomly generated integers, using Java threads and `Runnable`, then benchmarks configurations with 1, 2, 4, and 8 threads.

The implementation uses private per-thread reduction results and `Thread.join()` as the synchronization barrier. The benchmark also includes JVM warm-up runs, repeated measurements, median timing, and explicit correctness checks against both the other thread configurations and a sequential reference calculation.


# Part 1: Multiprocessor DAG Scheduling & Theoretical Bounds

## DAG task parameters

The task is defined by a DAG with seven nodes, a deadline of 15 ms, and a period of 20 ms.

| Node | Execution cost | Description |
|---|---:|---|
| `v1` | 3 ms | Start/ingestion |
| `v2` | 4 ms | Parallel processing |
| `v3` | 6 ms | Parallel processing |
| `v4` | 5 ms | Parallel processing |
| `v5` | 3 ms | Intermediate aggregation |
| `v6` | 4 ms | Intermediate aggregation |
| `v7` | 2 ms | Final sink |

The directed edges are:

- `v1 -> v2`, `v1 -> v3`, `v1 -> v4`
- `v2 -> v5`, `v3 -> v5`, `v3 -> v6`, `v4 -> v6`
- `v5 -> v7`, `v6 -> v7`

## 1. Total work

Total work is the sum of all node execution costs:

\[
C_1=3+4+6+5+3+4+2=27\text{ ms}
\]

Therefore, the total workload is **27 ms**.

## 2. Root-to-sink paths and critical path

The program enumerates all paths from root `v1` to sink `v7` and calculates each path's execution duration.

| Path | Duration |
|---|---:|
| `v1 -> v2 -> v5 -> v7` | 3 + 4 + 3 + 2 = 12 ms |
| `v1 -> v3 -> v5 -> v7` | 3 + 6 + 3 + 2 = 14 ms |
| `v1 -> v3 -> v6 -> v7` | 3 + 6 + 4 + 2 = 15 ms |
| `v1 -> v4 -> v6 -> v7` | 3 + 5 + 4 + 2 = 14 ms |

The longest path is:

\[
v_1\rightarrow v_3\rightarrow v_6\rightarrow v_7
\]

\[
L_1=3+6+4+2=15\text{ ms}
\]

Thus, the critical path length is **15 ms**.

## 3. Critical-path feasibility

The necessary critical-path condition is:

\[
L_1\leq D_1
\]

Substituting the supplied values:

\[
15\text{ ms}\leq15\text{ ms}
\]

The condition **passes**, with equality. The critical path is the longest chain of dependent operations. Those operations cannot all execute simultaneously because each depends on the completion of the preceding node. Consequently, adding more processor cores cannot make this dependency chain execute in less than its critical-path duration. If the critical path exceeded the deadline, the deadline could not be met, regardless of the number of cores.

Passing this necessary condition does not, by itself, prove that every other scheduling constraint is satisfied.

## 4. High-workload classification and Federated Scheduling bound

The workload ratio is:

\[
\frac{C_1}{D_1}=\frac{27}{15}=1.80
\]

Since 1.80 is greater than 1, the task is a **high-workload task** under the assignment's definition.

The supplied Federated Scheduling core expression is:

\[
m_1=\left\lceil\frac{C_1-L_1}{D_1-L_1}\right\rceil
\]

Substituting the values:

\[
m_1=\left\lceil\frac{27-15}{15-15}\right\rceil
=\left\lceil\frac{12}{0}\right\rceil
\]

The denominator is zero while the numerator is positive. Therefore, the supplied expression has no finite result for this task. The program detects this case and reports that no finite core count can be calculated from the stated bound; it does not attempt an invalid division or invent a core count.

The critical-path condition passes, but the Federated Scheduling expression is singular at this boundary case. This is an important distinction: passing the critical-path test does not make the core-bound expression finite.

Dedicated core allocation is important for high-workload DAG tasks because it reserves processing capacity for the task rather than allowing unrelated tasks to compete for those processors. This reduces inter-task interference and makes execution and response-time behavior more predictable. However, dedicated allocation does not remove dependencies inside the DAG, nor does it eliminate operating-system, synchronization, or hardware overhead. Those effects can make actual execution differ from ideal theoretical bounds.

## 5. Amdahl's Law for the DAG

The assignment specifies a serial fraction of 20% for Part 1:

\[
S=0.20
\]

For a finite number of cores \(N\), Amdahl's Law is:

\[
Speedup(N)\leq\frac{1}{S+\frac{1-S}{N}}
\]

The requested finite-core calculation uses \(N=m_1\). Since the supplied Federated Scheduling expression does not produce a finite \(m_1\), a finite-core speedup using that value cannot be calculated.

The asymptotic speedup as the number of cores approaches infinity is:

\[
Speedup_{\infty}=\frac{1}{S}=\frac{1}{0.20}=5
\]

The maximum theoretical speedup is therefore **5.0x**. Even with arbitrarily many cores, the 20% serial portion remains and limits the overall speedup.

---

# Part 2: Parallel Programming & Multithreaded Synchronization

## Program behavior

The program creates an array containing exactly **1,000,000 integers**, with each value generated uniformly from the inclusive range 1 through 1,000,000,000. The array is generated once and reused for all thread configurations so each configuration processes the same input data.

For each configuration \(T\in\{1,2,4,8\}\):

1. The array is divided into contiguous chunks. The start and end indices are calculated so that all array elements are assigned exactly once, including when the array size is not evenly divisible by the thread count.
2. One `ArrayReductionRunnable` object and one Java `Thread` are created for each chunk.
3. Each worker finds the minimum and maximum in its own chunk.
4. Each worker stores the results in its own `localMin` and `localMax` fields.
5. The main thread calls `join()` on every worker. Once all joins return, it combines the private results into the global minimum and maximum.

## Runnable and synchronization design

`ArrayReductionRunnable` implements Java's `Runnable` interface. Each instance receives the shared read-only array and the start/end indices of its assigned chunk. The worker does not modify the array or shared global minimum/maximum variables.

The local minimum and maximum are private instance fields belonging to each worker. Since each worker writes only its own fields, concurrent workers do not race while updating reduction results.

`Thread.join()` is used as the synchronization barrier. The main thread waits until all worker threads have terminated before reading their local results. It then performs the final reduction sequentially. This avoids a mutex or critical section inside the array-processing loop and reduces lock contention.

## Benchmark method

The program uses the following procedure to improve measurement stability:

- Three warm-up runs are performed for each thread configuration before measurements are collected.
- Eleven timed runs are performed for each configuration.
- The **median** of the eleven execution times is used in the report table. The median is less sensitive than a single measurement or arithmetic mean to occasional unusually long runs.
- `System.nanoTime()` is used for elapsed-time measurement, and the result is converted to milliseconds.
- Array initialization and the separate sequential correctness-reference scan are excluded from the timed interval.
- The timed interval includes worker-thread creation, thread startup, array scanning, `join()` waits, and the final combination of worker results. Thus, the benchmark measures the end-to-end threaded reduction operation, including thread-management and synchronization overhead.

The measured speedup is calculated using the one-thread measurement as the baseline:

\[
Measured\ Speedup(T)=\frac{Time(1)}{Time(T)}
\]

For Part 2, the assignment specifies a separate serial fraction of 5% for theoretical Amdahl speedup:

\[
Theoretical\ Speedup(T)=\frac{1}{0.05+\frac{0.95}{T}}
\]

Parallel efficiency is:

\[
Efficiency(T)=\frac{Measured\ Speedup(T)}{T}\times100\%
\]

**The 5% serial fraction applies to the Part 2 theoretical benchmark column. It is different from the 20% serial fraction used in Part 1.**

## Benchmark results

The following table records the program output from the updated implementation during one run. Execution times are in milliseconds. Because the array is generated randomly and the machine may be under different loads, subsequent runs can produce different minimum/maximum values and timing results.

| Threads (T) | Execution Time (ms) | Measured Speedup | Theoretical Amdahl Speedup (5%) | Parallel Efficiency |
|---:|---:|---:|---:|---:|
| 1 (Baseline) | 0.711 | 1.00x | 1.00x | 100.00% |
| 2 | 0.772 | 0.92x | 1.90x | 46.03% |
| 4 | 1.245 | 0.57x | 3.48x | 14.27% |
| 8 | 1.388 | 0.51x | 5.93x | 6.40% |

The single-thread configuration was fastest in this run. The measured speedup values below 1.0x for 2, 4, and 8 threads indicate slowdowns compared with the one-thread baseline. Increasing the thread count increased the execution time for this workload and benchmark method.

## Correctness verification

The updated program explicitly verifies the result from every thread configuration. It prints each configuration's minimum and maximum and reports `PASS` when they match the one-thread result. It also performs an independent sequential scan of the array and checks that the parallel result matches the sequential reference.

In a recorded run, the result was:

- Minimum: **1,672**
- Maximum: **999,998,322**
- 1-thread result matches other configurations: **PASS**
- 2-thread result matches other configurations: **PASS**
- 4-thread result matches other configurations: **PASS**
- 8-thread result matches other configurations: **PASS**
- Sequential reference verification: **PASS**

The random data changes between program executions, so the particular minimum and maximum shown above are not constants. The verification should continue to pass for each newly generated array.

## Interpretation of measured performance

The theoretical Amdahl values assume that the parallel portion scales ideally and that the only limitation is the specified 5% serial fraction. Actual performance also includes costs not represented by that simple model.

In this implementation, likely contributors to the measured slowdown include:

- **Thread creation and startup:** Each benchmark run creates new Java thread objects and starts them. This cost is included in the timed interval.
- **Synchronization latency:** The main thread waits for all workers to finish using `join()`.
- **Scheduling overhead:** The operating system must schedule the worker threads, which can add overhead, especially when the number of workers is larger than the available processor capacity.
- **Memory bandwidth and cache effects:** All workers read from the same array in separate regions. Multiple concurrent readers can compete for memory-system resources. Cache effects and memory access behavior can also affect timings.
- **Small computational workload per element:** Each element requires only two comparisons. The work may be too lightweight to offset the cost of creating and coordinating multiple threads.

These measurements do not prove that multithreading is always slower. They show that, for this array size, operation, machine, and implementation, the overhead measured by this benchmark exceeded the benefit of dividing the work among multiple threads.

---

# Written Reflection Questions

## 1. DAG Allocation vs. Real Thread Scheduling

Federated Scheduling assigns dedicated processors to high-workload real-time DAG tasks because their total execution work exceeds what one processor can complete within the deadline. Reserving processors prevents unrelated tasks from competing for the same dedicated processing capacity, reducing inter-task interference and making the task's execution more predictable. This is important when a real-time task must meet a fixed deadline.

Dedicated allocation does not remove the DAG's internal dependencies. A node cannot begin until its predecessor nodes have completed. In addition, real thread execution includes costs such as thread scheduling, synchronization, runtime management, and memory access. These costs can cause actual execution to lag behind ideal DAG speedup predictions. In this assignment's supplied values, the critical path equals the deadline, making the critical-path condition pass exactly, while the given Federated Scheduling core formula has a zero denominator and therefore yields no finite core count.

## 2. Amdahl's Law vs. Empirical Scaling

The theoretical Part 2 speedups are 1.00x, 1.90x, 3.48x, and 5.93x for 1, 2, 4, and 8 threads, respectively. The measured speedups in the recorded run are 1.00x, 0.92x, 0.57x, and 0.51x. Thus, the multithreaded configurations did not achieve the theoretical scaling; they were slower than the one-thread baseline.

Possible reasons include thread creation cost, synchronization latency from joining workers, operating-system scheduling overhead, memory bandwidth limitations, and cache effects. The array operation itself is simple, involving only minimum and maximum comparisons. For this workload, the extra work required to create and coordinate threads can outweigh the time saved by processing chunks concurrently. The benchmark includes thread creation and synchronization in its timed interval, so those costs are reflected in the measured speedup.

## 3. Synchronization Primitives

A private variable is owned by an individual thread, while a shared variable is accessible to multiple threads. If multiple threads update a shared variable without synchronization, their read and write operations can interleave and produce a data race or lost update.

In this program, each worker maintains private minimum and maximum values while scanning its assigned array segment. Workers do not update common global reduction variables. The main thread calls `join()` on every worker, which waits for completion and establishes the required visibility of each worker's completed results. Only after all workers have joined does the main thread combine their local results. This prevents concurrent updates to the global minimum and maximum and avoids locking on every array element, minimizing synchronization contention.

---
