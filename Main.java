import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;

class DAGNode 
{
    private final String id;
    private final double executionCost;

    public DAGNode(String id, double executionCost) 
    {
        this.id = id;
        this.executionCost = executionCost;
    }

    public String getId() 
    {
        return id;
    }

    public double getExecutionCost() 
    {
        return executionCost;
    }
}

class DAGTask 
{
    private final double deadline;
    private final double period;
    private final Map<String, DAGNode> nodes;
    private final Map<String, List<String>> successors;
    private final String root;
    private final String sink;

    public DAGTask(double deadline, double period, String root, String sink) 
    {
        this.deadline = deadline;
        this.period = period;
        this.root = root;
        this.sink = sink;
        this.nodes = new HashMap<>();
        this.successors = new HashMap<>();
    }

    public void addNode(String id, double executionCost) 
    {
        nodes.put(id, new DAGNode(id, executionCost));
        successors.put(id, new ArrayList<>());
    }

    public void addEdge(String from, String to) 
    {
        if (!nodes.containsKey(from) || !nodes.containsKey(to)) 
        {
            throw new IllegalArgumentException("Both DAG nodes must exist before adding an edge.");
        }
        successors.get(from).add(to);
    }

    public double getDeadline() 
    {
        return deadline;
    }

    public double getPeriod() 
    {
        return period;
    }

    public String getRoot() 
    {
        return root;
    }

    public String getSink() 
    {
        return sink;
    }

    public Map<String, DAGNode> getNodes() 
    {
        return nodes;
    }

    public List<String> getSuccessors(String id) 
    {
        return successors.get(id);
    }
}

class DAGAnalyzer 
{
    private final DAGTask task;
    private final Map<String, Double> longestPathMemo;

    public DAGAnalyzer(DAGTask task) 
    {
        this.task = task;
        this.longestPathMemo = new HashMap<>();
    }

    public double calculateTotalWork()
    {
        double total = 0.0;
        for (DAGNode node : task.getNodes().values()) 
        {
            total += node.getExecutionCost();
        }
        return total;
    }

    private double longestPathFrom(String nodeId) 
    {
        if (longestPathMemo.containsKey(nodeId)) 
        {
            return longestPathMemo.get(nodeId);
        }

        double longestSuccessorPath = 0.0;
        for (String successor : task.getSuccessors(nodeId)) 
        {
            longestSuccessorPath = Math.max(longestSuccessorPath, longestPathFrom(successor));
        }

        double result = task.getNodes().get(nodeId).getExecutionCost() + longestSuccessorPath;
        longestPathMemo.put(nodeId, result);
        return result;
    }

    public double calculateCriticalPath() 
    {
        longestPathMemo.clear();
        return longestPathFrom(task.getRoot());
    }

    public List<String> getAllPaths() 
    {
        List<String> paths = new ArrayList<>();
        enumeratePaths(task.getRoot(), new ArrayList<>(), paths);
        return paths;
    }

    private void enumeratePaths(String current, List<String> path, List<String> paths) 
    {
        path.add(current);
        if (current.equals(task.getSink())) 
        {
            paths.add(String.join(" -> ", path));
        } 
        else 
        {
            for (String next : task.getSuccessors(current)) 
            {
                enumeratePaths(next, path, paths);
            }
        }
        path.remove(path.size() - 1);
    }

    public boolean isFeasible(double criticalPath) 
    {
        return criticalPath <= task.getDeadline();
    }

    public boolean isHighWorkload(double totalWork) 
    {
        return totalWork / task.getDeadline() > 1.0;
    }

    public double calculateMinimumCores(double totalWork, double criticalPath) 
    {
        double numerator = totalWork - criticalPath;
        double denominator = task.getDeadline() - criticalPath;

        if (Math.abs(denominator) < 1.0e-12) 
        {
            if (numerator > 0.0) 
            {
                return Double.POSITIVE_INFINITY;
            }
            return 1.0;
        }
        if (denominator < 0.0) 
        {
            return Double.NaN;
        }
        return Math.ceil(numerator / denominator);
    }
}

class AmdahlLaw 
{
    public static double calculateSpeedup(double serialFraction, double cores) 
    {
        if (serialFraction < 0.0 || serialFraction > 1.0) 
        {
            throw new IllegalArgumentException("Serial fraction must be between 0 and 1.");
        }
        if (Double.isInfinite(cores)) 
        {
            return 1.0 / serialFraction;
        }
        if (cores < 1.0) 
        {
            throw new IllegalArgumentException("Core count must be at least 1.");
        }
        return 1.0 / (serialFraction + (1.0 - serialFraction) / cores);
    }

    public static double calculateLimit(double serialFraction) 
    {
        return serialFraction == 0.0 ? Double.POSITIVE_INFINITY : 1.0 / serialFraction;
    }
}

class ArrayReductionRunnable implements Runnable 
{
    private final int[] array;
    private final int start;
    private final int end;
    private int localMin;
    private int localMax;

    public ArrayReductionRunnable(int[] array, int start, int end) 
    {
        this.array = array;
        this.start = start;
        this.end = end;
        this.localMin = Integer.MAX_VALUE;
        this.localMax = Integer.MIN_VALUE;
    }

    @Override
    public void run() 
    {
        int min = Integer.MAX_VALUE;
        int max = Integer.MIN_VALUE;

        for (int i = start; i < end; i++) 
        {
            if (array[i] < min) 
            {
                min = array[i];
            }
            if (array[i] > max) 
            {
                max = array[i];
            }
        }

        localMin = min;
        localMax = max;
    }

    public int getLocalMin() 
    {
        return localMin;
    }

    public int getLocalMax() 
    {
        return localMax;
    }
}

class BenchmarkResult 
{
    private final int threadCount;
    private final double executionTimeMs;
    private final double measuredSpeedup;
    private final double theoreticalSpeedup;
    private final double parallelEfficiency;
    private final int minimum;
    private final int maximum;

    public BenchmarkResult(int threadCount, double executionTimeMs, double measuredSpeedup, double theoreticalSpeedup, double parallelEfficiency, int minimum, int maximum) 
    {
        this.threadCount = threadCount;
        this.executionTimeMs = executionTimeMs;
        this.measuredSpeedup = measuredSpeedup;
        this.theoreticalSpeedup = theoreticalSpeedup;
        this.parallelEfficiency = parallelEfficiency;
        this.minimum = minimum;
        this.maximum = maximum;
    }

    public void printRow() 
    {
        System.out.printf(Locale.US, "%-8d %-18.3f %-18s %-25s %-12s%n", threadCount, executionTimeMs, String.format(Locale.US, "%.2fx", measuredSpeedup), String.format(Locale.US, "%.2fx", theoreticalSpeedup), String.format(Locale.US, "%.2f%%", parallelEfficiency * 100.0));
    }

    public double getExecutionTimeMs() 
    {
        return executionTimeMs;
    }

    public BenchmarkResult withBaseline(double baselineTimeMs) 
    {
        double speedup = baselineTimeMs / executionTimeMs;
        return new BenchmarkResult(threadCount, executionTimeMs, speedup, theoreticalSpeedup, speedup / threadCount, minimum, maximum);
    }

    public int getMinimum() 
    {
        return minimum;
    }

    public int getMaximum() 
    {
        return maximum;
    }
}


public class Main 
{
    private static final int ARRAY_SIZE = 1_000_000;
    private static final int RANDOM_MIN = 1;
    private static final int RANDOM_MAX = 1_000_000_000;
    private static final double BENCHMARK_SERIAL_FRACTION = 0.05;

    public static void main(String[] args) 
    {
        runPartOne();
        runPartTwo();
    }

    private static void runPartOne() 
    {
        System.out.println("====================================================");
        System.out.println("PART 1: REAL-TIME DAG ANALYSIS");
        System.out.println("====================================================");

        DAGTask task = new DAGTask(15.0, 20.0, "v1", "v7");
        task.addNode("v1", 3.0);
        task.addNode("v2", 4.0);
        task.addNode("v3", 6.0);
        task.addNode("v4", 5.0);
        task.addNode("v5", 3.0);
        task.addNode("v6", 4.0);
        task.addNode("v7", 2.0);

        task.addEdge("v1", "v2");
        task.addEdge("v1", "v3");
        task.addEdge("v1", "v4");
        task.addEdge("v2", "v5");
        task.addEdge("v3", "v5");
        task.addEdge("v3", "v6");
        task.addEdge("v4", "v6");
        task.addEdge("v5", "v7");
        task.addEdge("v6", "v7");

        DAGAnalyzer analyzer = new DAGAnalyzer(task);
        double totalWork = analyzer.calculateTotalWork();
        double criticalPath = analyzer.calculateCriticalPath();

        System.out.printf(Locale.US, "Deadline (D1): %.2f ms%n", task.getDeadline());
        System.out.printf(Locale.US, "Period (T1):   %.2f ms%n", task.getPeriod());
        System.out.printf(Locale.US, "Total work (C1): %.2f ms%n", totalWork);

        System.out.println("\nAll root-to-sink paths:");
        for (String path : analyzer.getAllPaths()) 
        {
            String[] nodes = path.split(" -> ");
            double duration = 0.0;
            for (String nodeId : nodes) 
            {
                duration += task.getNodes().get(nodeId).getExecutionCost();
            }
            System.out.printf(Locale.US, "  %-24s = %.2f ms%n", path, duration);
        }

        System.out.printf(Locale.US, "Critical path (L1): %.2f ms%n", criticalPath);
        System.out.println("Critical-path deadline condition: " + (analyzer.isFeasible(criticalPath) ? "PASS (L1 <= D1)" : "FAIL (L1 > D1)"));
        System.out.printf(Locale.US, "Workload ratio (C1 / D1): %.2f%n", totalWork / task.getDeadline());
        System.out.println("High-workload task (C1 / D1 > 1): " + (analyzer.isHighWorkload(totalWork) ? "YES" : "NO"));

        double minimumCores = analyzer.calculateMinimumCores(totalWork, criticalPath);
        if (Double.isInfinite(minimumCores)) 
        {
            System.out.println("Federated Scheduling core bound: No finite core count (division by zero)");
            System.out.println("Reason: C1 > L1 and D1 - L1 = 0, so the supplied bound is unbounded.");
        } 
        else if (Double.isNaN(minimumCores)) 
        {
            System.out.println("Federated Scheduling core bound: Undefined because L1 > D1.");
        }
        else 
        {
            System.out.printf(Locale.US, "Minimum dedicated cores (m1): %.0f%n", minimumCores);
        }

        System.out.println("\nAmdahl's Law (20% serial portion):");
        if (Double.isInfinite(minimumCores)) 
        {
            System.out.println("Finite-core speedup: Not defined because the core bound is unbounded.");
        } 
        else if (!Double.isNaN(minimumCores)) 
        {
            System.out.printf(Locale.US, "Speedup using m1 cores: %.4fx%n", AmdahlLaw.calculateSpeedup(0.20, minimumCores));
        }
        System.out.printf(Locale.US, "Asymptotic speedup limit: %.4fx%n", AmdahlLaw.calculateLimit(0.20));
        System.out.println();
    }

    private static void runPartTwo() 
    {
        System.out.println("====================================================");
        System.out.println("PART 2: MULTITHREADED ARRAY REDUCTION");
        System.out.println("====================================================");

        int[] array = generateArray(ARRAY_SIZE);
        System.out.printf("Initialized %,d integers in the range %,d to %,d.%n", ARRAY_SIZE, RANDOM_MIN, RANDOM_MAX);

        int[] threadCounts = {1, 2, 4, 8};
        BenchmarkResult[] rawResults = new BenchmarkResult[threadCounts.length];
        BenchmarkResult[] results = new BenchmarkResult[threadCounts.length];

        for (int threadCount : threadCounts) 
        {
            runBenchmark(array, threadCount, 0.0);
        }

        for (int i = 0; i < threadCounts.length; i++) 
        {
            rawResults[i] = measureAverage(array, threadCounts[i], 3);
        }

        double baselineTimeMs = rawResults[0].getExecutionTimeMs();
        for (int i = 0; i < threadCounts.length; i++) 
        {
            results[i] = rawResults[i].withBaseline(baselineTimeMs);
        }

        System.out.println("\nParallel Array Reduction Benchmarking Summary (N = 1,000,000)");
        System.out.printf("%-8s %-18s %-18s %-25s %-12s%n", "Threads", "Execution Time (ms)", "Measured Speedup", "Theoretical Speedup (5%)", "Efficiency");
        System.out.println("-----------------------------------------------------------------------------------------------");
        for (BenchmarkResult result : results) 
        {
            result.printRow();
        }

        BenchmarkResult baseline = results[0];
        System.out.printf("\nFinal array minimum: %,d%n", baseline.getMinimum());
        System.out.printf("Final array maximum: %,d%n", baseline.getMaximum());
        System.out.println("All thread configurations should produce the same minimum and maximum.");
        System.out.println("Synchronization: each worker writes private results; Thread.join() waits " + "for every worker before the main thread performs the final reduction.");
    }

    private static int[] generateArray(int size) 
    {
        int[] array = new int[size];
        SplittableRandom random = new SplittableRandom();
        for (int i = 0; i < size; i++) 
        {
            array[i] = random.nextInt(RANDOM_MIN, RANDOM_MAX + 1);
        }
        return array;
    }

    private static BenchmarkResult measureAverage(int[] array, int threadCount, int repetitions) 
    {
        double totalTimeMs = 0.0;
        BenchmarkResult lastResult = null;
        for (int i = 0; i < repetitions; i++) 
        {
            lastResult = runBenchmark(array, threadCount, 0.0);
            totalTimeMs += lastResult.getExecutionTimeMs();
        }
        double averageTimeMs = totalTimeMs / repetitions;
        return new BenchmarkResult(threadCount, averageTimeMs, 1.0, AmdahlLaw.calculateSpeedup(BENCHMARK_SERIAL_FRACTION, threadCount), 1.0 / threadCount, lastResult.getMinimum(), lastResult.getMaximum());
    }

    private static BenchmarkResult runBenchmark(int[] array, int threadCount, double baselineTimeMs) 
    {
        ArrayReductionRunnable[] workers = new ArrayReductionRunnable[threadCount];
        Thread[] threads = new Thread[threadCount];
        long startTime = System.nanoTime();

        for (int i = 0; i < threadCount; i++) 
        {
            int start = i * array.length / threadCount;
            int end = (i + 1) * array.length / threadCount;
            workers[i] = new ArrayReductionRunnable(array, start, end);
            threads[i] = new Thread(workers[i], "Reduction-Worker-" + i);
            threads[i].start();
        }

        for (Thread thread : threads) 
        {
            try 
            {
                thread.join();
            } 
            catch (InterruptedException exception) 
            {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Benchmark interrupted while waiting for workers.", exception);
            }
        }

        int globalMin = Integer.MAX_VALUE;
        int globalMax = Integer.MIN_VALUE;
        for (ArrayReductionRunnable worker : workers) 
        {
            globalMin = Math.min(globalMin, worker.getLocalMin());
            globalMax = Math.max(globalMax, worker.getLocalMax());
        }

        long endTime = System.nanoTime();
        double executionTimeMs = (endTime - startTime) / 1_000_000.0;
        double measuredSpeedup = baselineTimeMs == 0.0 ? 1.0 : baselineTimeMs / executionTimeMs;
        double theoreticalSpeedup = AmdahlLaw.calculateSpeedup( BENCHMARK_SERIAL_FRACTION, threadCount);
        double efficiency = measuredSpeedup / threadCount;
        return new BenchmarkResult(threadCount, executionTimeMs, measuredSpeedup, theoreticalSpeedup, efficiency, globalMin, globalMax);
    }

    private static BenchmarkResult runBenchmarkResultWithBaseline( int[] array, int threadCount, double baselineTimeMs, BenchmarkResult original) 
    {
        return new BenchmarkResult(threadCount, baselineTimeMs, 1.0, AmdahlLaw.calculateSpeedup(BENCHMARK_SERIAL_FRACTION, threadCount), 1.0, original.getMinimum(), original.getMaximum());
    }
}

