using AiOps;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

var demo = args.Contains("--demo");
var root = Environment.GetEnvironmentVariable("AIOPS_DATA") ?? Path.Combine(Directory.GetCurrentDirectory(), ".local");
var engine = new Engine(demo ? Path.Combine(root, "demo-" + Guid.NewGuid().ToString("N")) : root, !demo);
if (demo)
{
    var now = DateTimeOffset.UtcNow;
    engine.SetTopology([new("gateway","service",null,now), new("payment","service",null,now),
        new("postgres","database",null,now), new("auth","service",null,now)],
        [new("gateway","payment","CALLS","demo"), new("payment","postgres","CALLS","demo"),
         new("gateway","auth","CALLS","demo")]);
    var samples = new[] {
        new Observation("1","lab","postgres","pool_usage",0.99,"ratio",now),
        new Observation("2","lab","payment","errors",0.25,"ratio",now.AddSeconds(10)),
        new Observation("3","lab","auth","memory",0.99,"ratio",now.AddSeconds(12))
    };
    foreach (var o in samples) engine.Ingest(o);
    Console.WriteLine(JsonSerializer.Serialize(engine.Data.Incidents, new JsonSerializerOptions(JsonSerializerDefaults.Web) { WriteIndented = true }));
    return;
}

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://127.0.0.1:5080");
builder.Services.AddHostedService(_ => new ResearchRunner(engine, root));
var app = builder.Build();
Directory.CreateDirectory(root);
var tokenPath = Path.Combine(root, "api-token");
if (!File.Exists(tokenPath)) File.WriteAllText(tokenPath, Convert.ToHexString(RandomNumberGenerator.GetBytes(32)));
var token = File.ReadAllText(tokenPath).Trim();
app.Use(async (ctx, next) => {
    if (ctx.Request.Method != "GET" && !CryptographicOperations.FixedTimeEquals(
        Encoding.UTF8.GetBytes(ctx.Request.Headers.Authorization.ToString()),
        Encoding.UTF8.GetBytes("Bearer " + token)))
    { ctx.Response.StatusCode = 401; return; }
    try { await next(); }
    catch (ArgumentException e) { ctx.Response.StatusCode = 400; await ctx.Response.WriteAsJsonAsync(new { error = e.Message }); }
    catch (InvalidOperationException e) { ctx.Response.StatusCode = 409; await ctx.Response.WriteAsJsonAsync(new { error = e.Message }); }
});
app.MapGet("/", () => Results.Content("""
<!doctype html><meta charset="utf-8"><title>AIOps</title>
<style>body{font:16px system-ui;max-width:1000px;margin:3rem auto}pre{background:#eee;padding:1rem;overflow:auto}</style>
<h1>AIOps</h1><p>Local incident dashboard · refreshes every 5 seconds</p><pre id="view">Loading…</pre>
<script>async function refresh(){try{view.textContent=JSON.stringify(await (await fetch('/incidents')).json(),null,2)}catch(e){view.textContent=String(e)}}refresh();setInterval(refresh,5000)</script>
""", "text/html"));
app.MapGet("/health", () => new { status = "ok" });
app.MapGet("/incidents", () => engine.Data.Incidents.ToArray());
app.MapGet("/topology", () => engine.Data.Topologies.LastOrDefault());
app.MapGet("/tasks", () => engine.Data.Tasks.ToArray());
app.MapGet("/audit", () => engine.Data.Audit.ToArray());
app.MapGet("/outbox", () => engine.Data.Outbox.Where(m => !m.Acknowledged).ToArray());
app.MapPost("/outbox/{id}/ack", (string id) => { engine.Acknowledge(id); return Results.NoContent(); });
app.MapGet("/plans", () => engine.Data.Plans.ToArray());
app.MapGet("/evidence", () => engine.Data.Evidence.ToArray());
app.MapGet("/catalog", () => Catalog.Faults);
app.MapGet("/catalog/changes", () => Catalog.Changes);
app.MapPost("/topology", (Topology t) => engine.SetTopology(t.Nodes, t.Edges));
app.MapPost("/observations", (Observation o) => engine.Ingest(o));
app.MapPost("/tasks", (ResearchTask t) => { engine.AddTask(t); return Results.Accepted(); });
app.MapPost("/schedule", (ScheduleInput s) => engine.Schedule(s.Budget, s.Emergency));
app.MapPost("/resources/observe", (ResourceSample s) => engine.ObserveResources(s));
app.MapPost("/evidence", (EvidenceInput e) => engine.ApplyEvidence(e.IncidentId, e.Node, e.Fault, e.Adjustment, e.Provenance));
app.MapPost("/experiments", (ExperimentInput e) => new ResearchWorker(root).Experiment(engine, e));
app.MapPost("/inference", (Dictionary<string, double> features) => new ResearchWorker(root).Predict(features));
string? Binding(string name)
{
    var path = Path.Combine(root, "executor.json");
    if (!File.Exists(path)) return null;
    var bytes = File.ReadAllBytes(path);
    var config = JsonSerializer.Deserialize<ExecutorConfig>(bytes, new JsonSerializerOptions(JsonSerializerDefaults.Web));
    if (config is null || !config.Targets.TryGetValue(name, out var t)) return null;
    return config.Context + "/" + t.Namespace + "/deployment/" + t.Deployment + " replicas=" + t.Replicas +
        " | " + Convert.ToHexString(SHA256.HashData(bytes));
}
app.MapPost("/plans", (PlanInput p) => engine.Plan(p.IncidentId, p.Operation, p.Target, Binding(p.Target)));
app.MapPost("/plans/{id}/approval", (string id, ApprovalInput a) => engine.Approve(id, a.Approve));
app.MapGet("/incidents/{id}/suggestions", (string id) => engine.Suggestions(id));
app.MapGet("/incidents/{id}/diagnosis", (string id) => engine.Diagnosis(id));
app.MapPost("/plans/{id}/verify", (string id) => engine.Verify(id));
app.MapPost("/plans/{id}/execute", async (string id) => {
    var configPath = Path.Combine(root, "executor.json");
    if (!File.Exists(configPath)) return Results.Conflict(new { error = "Executor disabled" });
    var config = JsonSerializer.Deserialize<ExecutorConfig>(File.ReadAllText(configPath),
        new JsonSerializerOptions(JsonSerializerDefaults.Web)) ?? throw new ArgumentException("Invalid executor config");
    var pending = engine.Data.Plans.FirstOrDefault(p => p.Id == id) ?? throw new ArgumentException("Unknown plan");
    if (pending.ExecutionBinding is null || pending.ExecutionBinding != Binding(pending.Target))
        return Results.Conflict(new { error = "Executor configuration changed; create a new plan" });
    if (!config.Targets.TryGetValue(pending.Target, out var target) ||
        !System.Text.RegularExpressions.Regex.IsMatch(target.Namespace, "^[a-z0-9][a-z0-9-]*$") ||
        !System.Text.RegularExpressions.Regex.IsMatch(target.Deployment, "^[a-z0-9][a-z0-9.-]*$") ||
        string.IsNullOrWhiteSpace(config.Context) || config.Context.StartsWith('-'))
        return Results.Conflict(new { error = "Target not allowed" });
    var p = engine.BeginExecution(id);
    var start = new ProcessStartInfo("kubectl") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
    foreach (var arg in new[] { "--context", config.Context, "--namespace", target.Namespace }) start.ArgumentList.Add(arg);
    var command = p.Operation switch {
        "restart" => new[] { "rollout", "restart", "deployment/" + target.Deployment },
        "rollback" => new[] { "rollout", "undo", "deployment/" + target.Deployment },
        "scale" when target.Replicas >= 1 && target.Replicas <= 10 =>
            new[] { "scale", "deployment/" + target.Deployment, "--replicas=" + target.Replicas },
        _ => Array.Empty<string>()
    };
    if (command.Length == 0) { engine.FinishExecution(id, false, "Invalid operation configuration"); return Results.Conflict(); }
    foreach (var arg in command) start.ArgumentList.Add(arg);
    try {
        using var proc = Process.Start(start) ?? throw new InvalidOperationException("Cannot start kubectl");
        var stdout = proc.StandardOutput.ReadToEndAsync();
        var stderr = proc.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        try { await proc.WaitForExitAsync(timeout.Token); }
        catch (OperationCanceledException) { proc.Kill(true); engine.FinishExecution(id, false, "Timeout; inspect cluster manually"); return Results.Conflict(new { error = "Execution outcome uncertain" }); }
        await stdout; await stderr;
        engine.FinishExecution(id, proc.ExitCode == 0, "kubectl exit " + proc.ExitCode);
        return Results.Ok(new { exitCode = proc.ExitCode });
    } catch (Exception e) {
        engine.FinishExecution(id, false, e.GetType().Name);
        return Results.Conflict(new { error = "Execution failed; inspect cluster" });
    }
});
Console.WriteLine("AIOps: http://127.0.0.1:5080 ; API token: " + tokenPath);
app.Run();

record ScheduleInput(Resources Budget, bool Emergency);
record EvidenceInput(string IncidentId, string Node, string Fault, double Adjustment, string Provenance);
record PlanInput(string IncidentId, string Operation, string Target);
record ApprovalInput(bool Approve);
record ExecutorTarget(string Namespace, string Deployment, int Replicas);
record ExecutorConfig(string Context, Dictionary<string, ExecutorTarget> Targets);
