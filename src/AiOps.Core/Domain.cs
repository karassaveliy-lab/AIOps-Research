namespace AiOps;

public record Node(string Id, string Kind, string? Namespace, DateTimeOffset ValidFrom, string? Name = null);
public record Edge(string From, string To, string Kind, string Source);
public record Topology(long Revision, Node[] Nodes, Edge[] Edges, DateTimeOffset? CreatedAt = null);
public record Observation(string Id, string Cluster, string Node, string Metric, double? Value,
    string Unit, DateTimeOffset Time, string Kind = "metric", double Quality = 1);
public record Anomaly(string Id, string Node, string Metric, double Score, DateTimeOffset Time, bool Critical);
public record Hypothesis(string Node, string Fault, double Score, string[] Supports, string[] Contradicts);
public record Incident(string Id, long Revision, string Cluster, long TopologyRevision,
    DateTimeOffset Started, DateTimeOffset Updated, List<Anomaly> Events, Hypothesis[] Ranking, string Status);
public record Fault(string Name, string[] Supports, string[] Contradicts);
public record Resources(double Cpu, double MemoryGb, double Gpu = 0);
public record ResourceSample(DateTimeOffset Time, Resources Allocatable, Resources Production,
    Resources Headroom, bool Pressure);
public record ResearchTask(string Id, Resources Request, double Utility, int Seconds, string State = "queued",
    string? Checkpoint = null, string Fault = "connection_exhaustion", int Repetitions = 10);
public record ActionPlan(string Id, string IncidentId, long Revision, string Operation, string Target,
    DateTimeOffset Expires, string State, string? ExecutionBinding = null, DateTimeOffset? ExecutedAt = null);
public record Audit(DateTimeOffset Time, string Action, string Subject, string Detail);
public record OutboxMessage(string Id, DateTimeOffset Time, string Type, string Subject, string Detail, bool Acknowledged);
public record Episode(string Cluster, string Node, string Metric, DateTimeOffset Last, int Hits, bool Open);
public record ChangeProfile(string Kind, int ExpectedSeconds, Dictionary<string, double> ExpectedDelta);

public static class Catalog
{
    public static readonly ChangeProfile[] Changes = [
        new("deployment", 300, new() { ["latency"] = 0.1, ["cpu"] = 0.05 }),
        new("maintenance", 600, new() { ["latency"] = 0.2 })
    ];
    public static readonly Fault[] Faults = [
        new("connection_exhaustion", ["pool_usage", "db_latency", "errors", "latency"], ["pool_free"]),
        new("cpu_saturation", ["cpu", "throttling", "latency", "errors"], ["cpu_idle"]),
        new("memory_pressure", ["memory", "oom", "restarts"], ["memory_free"]),
        new("network_latency", ["network", "timeouts", "latency"], ["network_healthy"]),
        new("regression", ["deployment", "errors", "latency"], []),
        new("lock_contention", ["lock_wait", "db_latency", "latency"], ["locks_free"]),
        new("queue_backlog", ["queue", "lag", "latency"], [])
    ];
    public static bool Compatible(string a, string b) =>
        a == b || Faults.Any(f => f.Supports.Contains(a) && f.Supports.Contains(b));
}
