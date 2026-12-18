using System.Diagnostics;
using System.Text.Json;
using System.Security.Cryptography;
using System.Text;

namespace AiOps;

public sealed class ResearchWorker(string root)
{
    static readonly SemaphoreSlim Slots = new(2);
    public async Task<object> Experiment(Engine engine, ExperimentInput input)
    {
        var incident = engine.Data.Incidents.FirstOrDefault(i => i.Id == input.IncidentId && i.Status == "open")
            ?? throw new ArgumentException("Unknown incident");
        if (!incident.Ranking.Any(h => h.Node == input.Node && h.Fault == input.Fault && h.Fault != "unknown"))
            throw new ArgumentException("Unknown hypothesis");
        if (input.Fidelity is not ("L1" or "L2" or "L3")) throw new ArgumentException("Unsupported fidelity");
        var request = input.Fidelity == "L1"
            ? JsonSerializer.Serialize(new { command = "simulate", fault = input.Fault,
                seed = input.Seed, intensity = input.Intensity, observedEffect = input.ObservedEffect })
            : JsonSerializer.Serialize(new { fidelity = input.Fidelity, fault = input.Fault,
                targetRole = input.TargetRole, scope = input.Scope, observedEffect = input.ObservedEffect });
        var script = input.Fidelity == "L1" ? null : Environment.GetEnvironmentVariable("AIOPS_TWIN");
        if (input.Fidelity != "L1" && string.IsNullOrEmpty(script))
            throw new InvalidOperationException("Set AIOPS_TWIN");
        string raw;
        if (input.Fidelity == "L1") raw = await Run(request);
        else
        {
            if (!engine.BeginPhysical()) throw new InvalidOperationException("Physical experiment requires fresh safe resource observations and an idle worker");
            using var cancel = new CancellationTokenSource();
            async Task Watch()
            {
                try {
                    while (!cancel.IsCancellationRequested) {
                        if (!engine.PhysicalSafe()) { cancel.Cancel(); break; }
                        await Task.Delay(250, cancel.Token);
                    }
                } catch (OperationCanceledException) { }
            }
            var watch = Watch();
            try { raw = await Run(request, script, cancel.Token); }
            finally { cancel.Cancel(); await watch; engine.EndPhysical(); }
        }
        using var doc = JsonDocument.Parse(raw);
        var id = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(input.IncidentId + input.Node + request))).ToLowerInvariant();
        var dir = Path.Combine(root, "experiments"); Directory.CreateDirectory(dir);
        File.WriteAllText(Path.Combine(dir, id + ".json"), raw);
        if (doc.RootElement.TryGetProperty("similarity", out var sim) && sim.ValueKind == JsonValueKind.Number)
        {
            double adjustment = 0.15 * (2 * sim.GetDouble() - 1);
            var updated = engine.ApplyEvidence(input.IncidentId, input.Node, input.Fault, adjustment, id);
            return new { id, result = doc.RootElement.Clone(), incident = updated };
        }
        return new { id, result = doc.RootElement.Clone(), incident };
    }
    public async Task<JsonElement> Predict(Dictionary<string, double> features)
    {
        var raw = await Run(JsonSerializer.Serialize(new { command = "predict_active",
            directory = Path.Combine(root, "models"), features }));
        using var doc = JsonDocument.Parse(raw); return doc.RootElement.Clone();
    }
    static async Task<string> Run(string request, string? script = null, CancellationToken cancellation = default)
    {
        if (!await Slots.WaitAsync(0, cancellation)) throw new InvalidOperationException("Research workers busy");
        try { return await RunProcess(request, script, cancellation); }
        finally { Slots.Release(); }
    }
    static async Task<string> RunProcess(string request, string? script, CancellationToken cancellation)
    {
        var worker = Environment.GetEnvironmentVariable("AIOPS_WORKER");
        var python = Environment.GetEnvironmentVariable("AIOPS_PYTHON");
        if (string.IsNullOrEmpty(worker) || string.IsNullOrEmpty(python))
            throw new InvalidOperationException("Set AIOPS_WORKER and AIOPS_PYTHON");
        var start = new ProcessStartInfo(python) { RedirectStandardInput = true, RedirectStandardOutput = true,
            RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
        start.ArgumentList.Add(script ?? worker);
        using var proc = Process.Start(start) ?? throw new InvalidOperationException("Worker unavailable");
        var output = proc.StandardOutput.ReadToEndAsync();
        var error = proc.StandardError.ReadToEndAsync();
        await proc.StandardInput.WriteAsync(request); proc.StandardInput.Close();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellation);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        try { await proc.WaitForExitAsync(timeout.Token); }
        catch (OperationCanceledException) { proc.Kill(true); throw new InvalidOperationException("Worker timed out"); }
        var raw = await output; await error;
        if (proc.ExitCode != 0) throw new InvalidOperationException("Worker failed: " + raw);
        return raw;
    }
}
public record ExperimentInput(string IncidentId, string Node, string Fault, int Seed, double Intensity,
    Dictionary<string, double>? ObservedEffect, string Fidelity = "L1", string TargetRole = "payment", string[]? Scope = null);
