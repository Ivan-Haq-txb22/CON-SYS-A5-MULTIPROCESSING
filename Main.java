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

