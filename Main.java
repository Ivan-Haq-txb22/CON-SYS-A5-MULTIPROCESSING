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