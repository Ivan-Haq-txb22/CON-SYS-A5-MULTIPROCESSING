import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;

public class Main {
    public static void main(String[] args) {
        System.out.println("Hello, World!");
    }
}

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