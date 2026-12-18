using System.Text.Json;

namespace AiOps;

public sealed class State
{
    public List<Topology> Topologies { get; set; } = [];
    public List<Observation> Observations { get; set; } = [];
    public List<Incident> Incidents { get; set; } = [];
    public List<ActionPlan> Plans { get; set; } = [];
    public List<Audit> Audit { get; set; } = [];
    public List<ResearchTask> Tasks { get; set; } = [];
    public List<JsonElement> Evidence { get; set; } = [];
    public List<Episode> Episodes { get; set; } = [];
    public List<ResourceSample> ResourceSamples { get; set; } = [];
    public DateTimeOffset? LastPressure { get; set; }
    public List<OutboxMessage> Outbox { get; set; } = [];
}

public sealed class Engine
{
    readonly object gate = new();
    readonly string file;
    readonly PostgresStore? postgres;
    bool storageFault;
    bool physicalExperiment;
    public State Data { get; private set; }
    static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web) { WriteIndented = true };
    public Engine(string directory, bool usePostgres = true)
    {
        Directory.CreateDirectory(directory);
        file = Path.Combine(directory, "state.json");
        var connection = Environment.GetEnvironmentVariable("AIOPS_POSTGRES");
        if (usePostgres && !string.IsNullOrWhiteSpace(connection))
        {
            postgres = new(connection); Data = postgres.Load();
        }
        else Data = File.Exists(file) ? JsonSerializer.Deserialize<State>(File.ReadAllText(file), Json) ?? new() : new();
    }
    void Save()
    {
        if (storageFault) throw new InvalidOperationException("Storage fault; restart after recovery");
        try {
            if (postgres is not null) { postgres.Save(Data); return; }
            var tmp = file + ".tmp";
            File.WriteAllText(tmp, JsonSerializer.Serialize(Data, Json));
            File.Move(tmp, file, true);
        } catch { storageFault = true; throw; }
    }
    void Log(string action, string id, string detail)
    {
        var time = DateTimeOffset.UtcNow;
        Data.Audit.Add(new(time, action, id, detail));
        Data.Outbox.Add(new(Guid.NewGuid().ToString("N"), time, action, id, detail, false));
    }
    public void Acknowledge(string id)
    {
        lock (gate)
        {
            int n = Data.Outbox.FindIndex(m => m.Id == id);
            if (n < 0) throw new ArgumentException("Unknown message");
            Data.Outbox[n] = Data.Outbox[n] with { Acknowledged = true }; Save();
        }
    }
    public Topology SetTopology(Node[] nodes, Edge[] edges)
    {
        lock (gate)
        {
            if (nodes.Select(n => n.Id).Distinct().Count() != nodes.Length ||
                edges.Any(e => !nodes.Any(n => n.Id == e.From) || !nodes.Any(n => n.Id == e.To)))
                throw new ArgumentException("Duplicate node or dangling edge");
            var t = new Topology((Data.Topologies.LastOrDefault()?.Revision ?? 0) + 1, nodes, edges, DateTimeOffset.UtcNow);
            Data.Topologies.Add(t); Log("topology", t.Revision.ToString(), "snapshot"); Save(); return t;
        }
    }
    static double? Distance(Topology? t, string a, string b)
    {
        if (a == b) return 0;
        if (t is null) return null;
        var seen = new HashSet<string> { a };
        var queue = new Queue<(string, int)>(); queue.Enqueue((a, 0));
        while (queue.TryDequeue(out var item))
            foreach (var e in t.Edges.Where(e => e.Kind is "CALLS" or "ROUTES_TO" or "RUNS_ON" or "MOUNTS"))
            {
                var next = e.From == item.Item1 ? e.To : e.To == item.Item1 ? e.From : null;
                if (next is null || !seen.Add(next)) continue;
                if (next == b) return item.Item2 + 1;
                queue.Enqueue((next, item.Item2 + 1));
            }
        return null;
    }
    public object Ingest(Observation o)
    {
        lock (gate)
        {
            if (string.IsNullOrWhiteSpace(o.Id) || string.IsNullOrWhiteSpace(o.Node) ||
                string.IsNullOrWhiteSpace(o.Cluster) || o.Quality is < 0 or > 1 ||
                (o.Value.HasValue && !double.IsFinite(o.Value.Value))) throw new ArgumentException("Invalid observation");
            if (Data.Observations.Any(x => x.Id == o.Id && x.Cluster == o.Cluster)) return new { status = "duplicate" };
            Data.Observations.Add(o);
            var history = Data.Observations.Where(x => x.Id != o.Id && x.Cluster == o.Cluster &&
                x.Node == o.Node && x.Metric == o.Metric && x.Unit == o.Unit && x.Time < o.Time &&
                x.Value.HasValue && x.Quality > 0).OrderByDescending(x => x.Time).Take(120)
                .Select(x => x.Value!.Value).Order().ToArray();
            if ((!o.Value.HasValue && o.Kind is not ("deployment" or "maintenance")) || o.Quality == 0)
            { Save(); return new { status = "unknown" }; }
            double v = o.Value ?? 0;
            bool critical = o.Metric switch {
                "errors" => v >= 0.1, "cpu" or "memory" or "pool_usage" => v >= 0.95,
                "availability" => v == 0, "oom" => v > 0, _ => false
            };
            double score = critical ? 1 : 0;
            double expectedDelta = 0;
            foreach (var change in Data.Observations.Where(x => x.Cluster == o.Cluster && x.Node == o.Node &&
                x.Time <= o.Time && x.Kind is "deployment" or "maintenance"))
            {
                var profile = Catalog.Changes.FirstOrDefault(c => c.Kind == change.Kind);
                if (profile is not null && (o.Time - change.Time).TotalSeconds <= profile.ExpectedSeconds &&
                    profile.ExpectedDelta.TryGetValue(o.Metric, out var delta)) expectedDelta += delta;
            }
            if (history.Length >= 8)
            {
                double med = Median(history);
                double mad = Median(history.Select(x => Math.Abs(x - med)).Order().ToArray());
                double scale = Math.Max(mad, Math.Max(Math.Abs(med) * 0.01, 0.000001));
                score = Math.Max(score, Math.Min(1, Math.Abs(0.6745 * (v - med - expectedDelta) / scale) / 7) * o.Quality);
                var seasonal = Data.Observations.Where(x => x.Cluster == o.Cluster && x.Node == o.Node &&
                    x.Metric == o.Metric && x.Unit == o.Unit && x.Time < o.Time.AddDays(-1) &&
                    x.Time.Hour == o.Time.Hour && x.Value.HasValue && x.Quality > 0)
                    .OrderByDescending(x => x.Time).Take(120).Select(x => x.Value!.Value).Order().ToArray();
                if (seasonal.Length >= 8)
                {
                    var sm = Median(seasonal);
                    var sd = Math.Max(Median(seasonal.Select(x => Math.Abs(x - sm)).Order().ToArray()), Math.Max(Math.Abs(sm) * .01, .000001));
                    score = Math.Max(score, Math.Min(1, Math.Abs(.6745 * (v - sm) / sd) / 7) * o.Quality);
                }
                score = Math.Max(score, Multivariate(o) * o.Quality);
            }
            if (o.Kind is "deployment" or "maintenance") score = Math.Max(score, 0.7);
            var metric = o.Kind is "deployment" or "maintenance" ? o.Kind : o.Metric;
            int ep = Data.Episodes.FindIndex(e => e.Cluster == o.Cluster && e.Node == o.Node && e.Metric == metric);
            var previous = ep < 0 ? null : Data.Episodes[ep];
            if (previous is null || o.Time >= previous.Last)
            {
                int hits = score >= .5 ? (previous?.Hits ?? 0) + 1 : 0;
                bool open = critical || o.Kind is "deployment" or "maintenance" || hits >= 2 ||
                    (previous?.Open == true && score >= .3);
                var episode = new Episode(o.Cluster, o.Node, metric, o.Time, hits, open);
                if (ep < 0) Data.Episodes.Add(episode); else Data.Episodes[ep] = episode;
                if (!open || previous?.Open == true)
                { Save(); return new { status = open ? "episode_active" : "normal", score }; }
            }
            else if (!critical && score < .5) { Save(); return new { status = "late", score }; }
            var a = new Anomaly(o.Id, o.Node, metric, score, o.Time, critical);
            var t = Data.Topologies.LastOrDefault(x => x.CreatedAt.HasValue && x.CreatedAt.Value <= o.Time)
                ?? Data.Topologies.FirstOrDefault();
            var match = Data.Incidents.Where(i => i.Cluster == o.Cluster && i.Status == "open" &&
                Math.Abs((o.Time - i.Updated).TotalMinutes) <= 10)
                .Select(i => (incident: i, score: i.Events.Select(e => {
                    var d = Distance(t, e.Node, o.Node);
                    if (d is null || !Catalog.Compatible(e.Metric, a.Metric)) return 0.0;
                    return 0.4 * Math.Exp(-Math.Abs((e.Time - o.Time).TotalSeconds) / 600)
                        + 0.6 * Math.Exp(-0.4 * d.Value);
                }).Average())).Where(x => x.score >= 0.65).OrderByDescending(x => x.score).FirstOrDefault();
            var inc = match.incident;
            if (inc is null)
            {
                inc = new(Guid.NewGuid().ToString("N"), 0, o.Cluster, t?.Revision ?? 0, o.Time, o.Time, [], [], "open");
                Data.Incidents.Add(inc);
            }
            inc.Events.Add(a);
            inc = inc with { Revision = inc.Revision + 1, Started = inc.Started < o.Time ? inc.Started : o.Time,
                Updated = inc.Updated > o.Time ? inc.Updated : o.Time };
            var pinned = Data.Topologies.FirstOrDefault(x => x.Revision == inc.TopologyRevision) ?? t;
            inc = inc with { Ranking = RestoreEvidence(inc.Id, Rank(inc, pinned)) };
            Data.Incidents[Data.Incidents.FindIndex(i => i.Id == inc.Id)] = inc;
            Log("incident.revised", inc.Id, inc.Revision.ToString()); Save();
            return new { status = "anomaly", incident = inc };
        }
    }
    static double Median(double[] a) => a.Length % 2 == 1 ? a[a.Length / 2] : (a[a.Length / 2 - 1] + a[a.Length / 2]) / 2;
    double Multivariate(Observation o)
    {
        if (o.Metric is not ("latency" or "queue" or "errors") || !o.Value.HasValue) return 0;
        var context = Data.Observations.Where(x => x.Cluster == o.Cluster && x.Node == o.Node &&
            x.Metric == "rps" && x.Value.HasValue && x.Quality > 0 && x.Time <= o.Time)
            .GroupBy(x => x.Time.ToUnixTimeSeconds() / 15).ToDictionary(g => g.Key, g => g.Last().Value!.Value);
        var pairs = Data.Observations.Where(x => x.Id != o.Id && x.Cluster == o.Cluster && x.Node == o.Node &&
            x.Metric == o.Metric && x.Unit == o.Unit && x.Time < o.Time && x.Value.HasValue && x.Quality > 0 &&
            context.ContainsKey(x.Time.ToUnixTimeSeconds() / 15)).OrderByDescending(x => x.Time).Take(120)
            .Select(x => (X: context[x.Time.ToUnixTimeSeconds() / 15], Y: x.Value!.Value)).ToArray();
        if (pairs.Length < 12 || !context.TryGetValue(o.Time.ToUnixTimeSeconds() / 15, out var current)) return 0;
        double mx = pairs.Average(p => p.X), my = pairs.Average(p => p.Y);
        double variance = pairs.Sum(p => (p.X - mx) * (p.X - mx));
        if (variance < 1e-9) return 0;
        double slope = pairs.Sum(p => (p.X - mx) * (p.Y - my)) / variance;
        var residuals = pairs.Select(p => p.Y - (my + slope * (p.X - mx))).Order().ToArray();
        double median = Median(residuals);
        double mad = Math.Max(Median(residuals.Select(r => Math.Abs(r - median)).Order().ToArray()), Math.Max(Math.Abs(my) * .01, 1e-6));
        return Math.Min(1, Math.Abs(.6745 * (o.Value.Value - my - slope * (current - mx) - median) / mad) / 7);
    }
    Hypothesis[] RestoreEvidence(string incidentId, Hypothesis[] ranking)
    {
        foreach (var e in Data.Evidence)
        {
            if (!e.TryGetProperty("incidentId", out var id) || id.GetString() != incidentId) continue;
            var node = e.GetProperty("node").GetString(); var fault = e.GetProperty("fault").GetString();
            var delta = e.GetProperty("adjustment").GetDouble();
            ranking = ranking.Select(h => h.Node == node && h.Fault == fault ? h with { Score = Math.Clamp(h.Score + delta, 0, 1) } : h).ToArray();
        }
        return ranking.OrderByDescending(h => h.Score).ToArray();
    }
    static Hypothesis[] Rank(Incident i, Topology? t)
    {
        var nodes = i.Events.Select(e => e.Node).Concat(t?.Nodes.Select(n => n.Id) ?? []).Distinct();
        var ranked = new List<Hypothesis>();
        foreach (var node in nodes)
        foreach (var f in Catalog.Faults)
        {
            var supports = i.Events.Where(e => f.Supports.Contains(e.Metric) && Distance(t, node, e.Node) != null)
                .Select(e => e.Metric).Distinct().ToArray();
            if (supports.Length == 0) continue;
            var conflicts = i.Events.Where(e => f.Contradicts.Contains(e.Metric) && e.Node == node).Select(e => e.Metric).ToArray();
            double coverage = i.Events.Where(e => f.Supports.Contains(e.Metric)).Sum(e =>
                Math.Exp(-0.4 * (Distance(t, node, e.Node) ?? 100))) / i.Events.Count;
            ranked.Add(new(node, f.Name, Math.Max(0, coverage - 0.3 * conflicts.Length), supports, conflicts));
        }
        return ranked.OrderByDescending(h => h.Score).ThenBy(h => h.Node).Take(11)
            .Append(new("unknown", "unknown", 0.25, [], [])).OrderByDescending(h => h.Score).ToArray();
    }
    public void AddTask(ResearchTask task)
    {
        lock (gate) {
            if (task.Request.Cpu <= 0 || task.Request.MemoryGb <= 0 || task.Seconds <= 0 ||
                task.Request.Gpu < 0 || !double.IsFinite(task.Utility) || task.Repetitions is < 1 or > 100 ||
                task.Fault is not ("connection_exhaustion" or "cpu_saturation" or "network_latency" or "queue_backlog") ||
                Data.Tasks.Any(t => t.Id == task.Id))
                throw new ArgumentException("Invalid or duplicate task");
            Data.Tasks.Add(task with { State = "queued" }); Save();
        }
    }
    public object Schedule(Resources budget, bool emergency)
    {
        lock (gate)
        {
            if (budget.Cpu < 0 || budget.MemoryGb < 0 || budget.Gpu < 0) throw new ArgumentException("Invalid budget");
            if (Data.ResourceSamples.Count > 0)
            {
                var (safe, blocked) = EstimateBudget();
                if (physicalExperiment) safe = new(Math.Max(0, safe.Cpu - 1), Math.Max(0, safe.MemoryGb - .5), safe.Gpu);
                budget = new(Math.Min(budget.Cpu, safe.Cpu), Math.Min(budget.MemoryGb, safe.MemoryGb), Math.Min(budget.Gpu, safe.Gpu));
                emergency |= blocked;
            }
            var running = Data.Tasks.Where(t => t.State == "running").OrderBy(t => t.Utility).ToList();
            double cpu = running.Sum(t => t.Request.Cpu), mem = running.Sum(t => t.Request.MemoryGb), gpu = running.Sum(t => t.Request.Gpu);
            foreach (var task in running)
            {
                if (!emergency && cpu <= budget.Cpu && mem <= budget.MemoryGb && gpu <= budget.Gpu) break;
                Replace(task with { State = "suspended" }); cpu -= task.Request.Cpu; mem -= task.Request.MemoryGb; gpu -= task.Request.Gpu;
                Log("task.suspended", task.Id, "resource pressure");
            }
            if (!emergency)
                foreach (var task in Data.Tasks.Where(t => t.State is "queued" or "suspended").OrderByDescending(t => t.Utility).ToArray())
                {
                    if (cpu + task.Request.Cpu > budget.Cpu || mem + task.Request.MemoryGb > budget.MemoryGb || gpu + task.Request.Gpu > budget.Gpu) continue;
                    Replace(task with { State = "running" }); cpu += task.Request.Cpu; mem += task.Request.MemoryGb; gpu += task.Request.Gpu;
                    Log("task.admitted", task.Id, "budget available");
                }
            Save(); return new { tasks = Data.Tasks, used = new Resources(cpu, mem, gpu) };
        }
    }
    public bool BeginPhysical()
    {
        lock (gate)
        {
            if (physicalExperiment || Data.Tasks.Any(t => t.State == "running") || !PhysicalSafe()) return false;
            physicalExperiment = true; return true;
        }
    }
    public bool PhysicalSafe()
    {
        lock (gate)
        {
            if (storageFault || Data.ResourceSamples.Count == 0) return false;
            var (budget, blocked) = EstimateBudget();
            return !blocked && budget.Cpu >= 1 && budget.MemoryGb >= .5;
        }
    }
    public void EndPhysical() { lock (gate) physicalExperiment = false; }
    (Resources Budget, bool Blocked) EstimateBudget()
    {
        var samples = Data.ResourceSamples;
        if (samples.Count == 0) return (new(0, 0), true);
        var latest = samples[^1]; var now = DateTimeOffset.UtcNow;
        bool unsafeNow = latest.Pressure || (now - latest.Time).TotalSeconds > 60;
        if (unsafeNow) Data.LastPressure = now;
        bool blocked = unsafeNow || (Data.LastPressure.HasValue && (now - Data.LastPressure.Value).TotalSeconds < 30);
        double Available(Func<Resources, double> get)
        {
            var history = samples.TakeLast(20).Select(s => get(s.Production)).Order().ToArray();
            double upper = history[(int)Math.Ceiling((history.Length - 1) * .9)];
            double demand = Math.Max(upper, get(latest.Production));
            return Math.Max(0, get(latest.Allocatable) - demand - get(latest.Headroom));
        }
        return (new(Available(r => r.Cpu), Available(r => r.MemoryGb), Available(r => r.Gpu)), blocked);
    }
    public object ObserveResources(ResourceSample sample)
    {
        lock (gate)
        {
            static bool Valid(Resources r) => double.IsFinite(r.Cpu) && double.IsFinite(r.MemoryGb) &&
                double.IsFinite(r.Gpu) && r.Cpu >= 0 && r.MemoryGb >= 0 && r.Gpu >= 0;
            if (!Valid(sample.Allocatable) || !Valid(sample.Production) || !Valid(sample.Headroom) ||
                sample.Time > DateTimeOffset.UtcNow.AddSeconds(5) ||
                (Data.ResourceSamples.Count > 0 && sample.Time <= Data.ResourceSamples[^1].Time))
                throw new ArgumentException("Invalid resource sample");
            Data.ResourceSamples.Add(sample);
            if (Data.ResourceSamples.Count > 240) Data.ResourceSamples.RemoveAt(0);
            var (budget, blocked) = EstimateBudget();
            Schedule(budget, blocked);
            return new { budget, blocked };
        }
    }
    public void SafetyTick()
    {
        lock (gate)
        {
            if (Data.ResourceSamples.Count == 0 || !Data.Tasks.Any(t => t.State == "running")) return;
            var (budget, blocked) = EstimateBudget();
            if (physicalExperiment) budget = new(Math.Max(0, budget.Cpu - 1), Math.Max(0, budget.MemoryGb - .5), budget.Gpu);
            if (blocked || Data.Tasks.Where(t => t.State == "running").Sum(t => t.Request.Cpu) > budget.Cpu ||
                Data.Tasks.Where(t => t.State == "running").Sum(t => t.Request.MemoryGb) > budget.MemoryGb ||
                Data.Tasks.Where(t => t.State == "running").Sum(t => t.Request.Gpu) > budget.Gpu)
                Schedule(budget, blocked);
        }
    }
    void Replace(ResearchTask t) => Data.Tasks[Data.Tasks.FindIndex(x => x.Id == t.Id)] = t;
    public ResearchTask? NextTask() { lock (gate) return Data.Tasks.FirstOrDefault(t => t.State == "running"); }
    public bool IsRunning(string id) { lock (gate) return Data.Tasks.Any(t => t.Id == id && t.State == "running"); }
    public void TaskFinished(string id, string checkpoint, bool success)
    {
        lock (gate)
        {
            var task = Data.Tasks.First(t => t.Id == id);
            Replace(task with { Checkpoint = checkpoint, State = task.State == "running" ? (success ? "completed" : "failed") : task.State });
            Log("task.checkpoint", id, checkpoint); Save();
        }
    }
    public ActionPlan Plan(string incidentId, string operation, string target, string? binding)
    {
        lock (gate)
        {
            var i = Data.Incidents.FirstOrDefault(x => x.Id == incidentId && x.Status == "open") ?? throw new ArgumentException("Unknown incident");
            if (operation is not ("restart" or "rollback" or "scale")) throw new ArgumentException("Operation not allowed");
            if (!i.Events.Any(e => e.Node == target)) throw new ArgumentException("Target outside incident");
            var p = new ActionPlan(Guid.NewGuid().ToString("N"), i.Id, i.Revision, operation, target, DateTimeOffset.UtcNow.AddMinutes(10), "pending", binding);
            Data.Plans.Add(p); Log("plan.created", p.Id, operation); Save(); return p;
        }
    }
    public ActionPlan Approve(string id, bool approve)
    {
        lock (gate)
        {
            int n = Data.Plans.FindIndex(p => p.Id == id);
            if (n < 0) throw new ArgumentException("Unknown plan");
            var p = Data.Plans[n];
            if (p.State != "pending" || p.Expires <= DateTimeOffset.UtcNow ||
                !Data.Incidents.Any(i => i.Id == p.IncidentId && i.Revision == p.Revision && i.Status == "open"))
                throw new InvalidOperationException("Stale plan");
            p = p with { State = approve ? "approved" : "rejected" }; Data.Plans[n] = p;
            Log("plan." + p.State, id, p.Operation); Save(); return p;
        }
    }
    public void AddEvidence(JsonElement e) { lock (gate) { Data.Evidence.Add(e.Clone()); Save(); } }
    public Incident ApplyEvidence(string incidentId, string node, string fault, double adjustment, string provenance)
    {
        lock (gate)
        {
            if (!double.IsFinite(adjustment) || Math.Abs(adjustment) > 0.3) throw new ArgumentException("Invalid adjustment");
            int n = Data.Incidents.FindIndex(i => i.Id == incidentId && i.Status == "open");
            if (n < 0) throw new ArgumentException("Unknown incident");
            var i = Data.Incidents[n];
            if (!i.Ranking.Any(h => h.Node == node && h.Fault == fault && h.Fault != "unknown"))
                throw new ArgumentException("Unknown hypothesis");
            if (Data.Evidence.Any(e => e.TryGetProperty("provenance", out var p) && p.GetString() == provenance))
                throw new InvalidOperationException("Duplicate evidence");
            var evidence = JsonSerializer.SerializeToElement(new { incidentId, node, fault, adjustment, provenance });
            Data.Evidence.Add(evidence);
            i = i with { Revision = i.Revision + 1, Ranking = i.Ranking.Select(h =>
                h.Node == node && h.Fault == fault ? h with { Score = Math.Clamp(h.Score + adjustment, 0, 1) } : h)
                .OrderByDescending(h => h.Score).ToArray() };
            Data.Incidents[n] = i; Log("evidence.applied", incidentId, provenance); Save(); return i;
        }
    }
    public ActionPlan BeginExecution(string id)
    {
        lock (gate)
        {
            if (storageFault) throw new InvalidOperationException("Storage unavailable");
            int n = Data.Plans.FindIndex(p => p.Id == id);
            if (n < 0) throw new ArgumentException("Unknown plan");
            var p = Data.Plans[n];
            if (p.State != "approved" || p.Expires <= DateTimeOffset.UtcNow ||
                !Data.Incidents.Any(i => i.Id == p.IncidentId && i.Revision == p.Revision && i.Status == "open"))
                throw new InvalidOperationException("Plan is stale or unapproved");
            p = p with { State = "executing" }; Data.Plans[n] = p; Log("execution.started", id, p.Target); Save(); return p;
        }
    }
    public void FinishExecution(string id, bool success, string detail)
    {
        lock (gate)
        {
            int n = Data.Plans.FindIndex(p => p.Id == id && p.State == "executing");
            if (n < 0) throw new InvalidOperationException("Execution not active");
            Data.Plans[n] = Data.Plans[n] with { State = success ? "executed" : "failed",
                ExecutedAt = success ? DateTimeOffset.UtcNow : null };
            Log("execution.finished", id, detail); Save();
        }
    }
    public object Verify(string id)
    {
        lock (gate)
        {
            var p = Data.Plans.FirstOrDefault(x => x.Id == id && x.State == "executed")
                ?? throw new InvalidOperationException("No executed plan");
            var incident = Data.Incidents.First(i => i.Id == p.IncidentId);
            var nodes = incident.Events.Where(e => e.Metric == "errors").Select(e => e.Node).Distinct().ToArray();
            var now = DateTimeOffset.UtcNow;
            bool recovered = nodes.Length > 0 && p.ExecutedAt.HasValue && nodes.All(node => {
                var samples = Data.Observations.Where(o => o.Cluster == incident.Cluster && o.Node == node &&
                    o.Metric == "errors" && o.Time >= p.ExecutedAt.Value && o.Time >= now.AddSeconds(-360) && o.Time <= now)
                    .OrderBy(o => o.Time).ToArray();
                return samples.Length >= 2 && samples[0].Time <= now.AddSeconds(-300) &&
                    (now - samples[^1].Time).TotalSeconds <= 60 &&
                    samples.All(s => s.Quality >= .8 && s.Value.HasValue && s.Value.Value < .01) &&
                    samples.Zip(samples.Skip(1), (a, b) => (b.Time - a.Time).TotalSeconds).All(gap => gap <= 60);
            });
            if (recovered)
            {
                int n = Data.Incidents.FindIndex(i => i.Id == p.IncidentId);
                Data.Incidents[n] = Data.Incidents[n] with { Status = "recovered", Revision = Data.Incidents[n].Revision + 1 };
            }
            Log("verification", id, recovered ? "recovered" : "monitoring"); Save();
            return new { status = recovered ? "recovered" : "monitoring" };
        }
    }
    public object Suggestions(string id)
    {
        lock (gate)
        {
            var i = Data.Incidents.FirstOrDefault(x => x.Id == id && x.Status == "open")
                ?? throw new ArgumentException("Unknown incident");
            var top = i.Ranking.FirstOrDefault(h => h.Fault != "unknown");
            if (top is null) return Array.Empty<object>();
            var target = i.Events.Any(e => e.Node == top.Node) ? top.Node : i.Events.First().Node;
            var operations = top.Fault == "regression" ? new[] { "rollback", "restart" } : new[] { "restart", "scale" };
            return operations.Select((op, index) => new { operation = op, target,
                reason = "Catalog suggestion for " + top.Fault, priority = index + 1,
                requiresApproval = true, requiresPreconditionReview = true }).ToArray();
        }
    }
    public object Diagnosis(string id)
    {
        lock (gate)
        {
            var i = Data.Incidents.FirstOrDefault(x => x.Id == id) ?? throw new ArgumentException("Unknown incident");
            var candidates = i.Ranking.Where(h => h.Fault != "unknown").ToArray();
            var top = candidates.FirstOrDefault();
            double margin = top is null ? 0 : top.Score - (candidates.Skip(1).FirstOrDefault()?.Score ?? .25);
            bool sufficient = top is not null && top.Score >= .5 && margin >= .1 && top.Contradicts.Length == 0;
            return new { incidentId = id, revision = i.Revision, status = sufficient ? "provisional" : "abstain",
                margin, ranking = i.Ranking, scoreIsProbability = false,
                next = sufficient ? "review_action" : "collect_evidence_or_experiment" };
        }
    }
}
