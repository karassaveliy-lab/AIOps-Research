using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace AiOps;

// One local worker at a time. Suspended work must exit before another process starts.
public sealed class ResearchRunner(Engine engine, string root) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var python = Environment.GetEnvironmentVariable("AIOPS_PYTHON");
        var worker = Environment.GetEnvironmentVariable("AIOPS_WORKER");
        if (string.IsNullOrEmpty(python) || string.IsNullOrEmpty(worker)) return;
        while (!stoppingToken.IsCancellationRequested)
        {
            engine.SafetyTick();
            var task = engine.NextTask();
            if (task is null) { await Task.Delay(1000, stoppingToken); continue; }
            var key = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(task.Id)));
            var dir = Path.Combine(root, "jobs", key); Directory.CreateDirectory(dir);
            var checkpoint = Path.Combine(dir, "checkpoint.json");
            var stop = Path.Combine(dir, "stop");
            if (File.Exists(stop)) File.Delete(stop);
            try
            {
                var start = new ProcessStartInfo(python) { RedirectStandardInput = true, RedirectStandardOutput = true,
                    RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
                start.ArgumentList.Add(worker);
                using var process = Process.Start(start) ?? throw new InvalidOperationException();
                var output = process.StandardOutput.ReadToEndAsync();
                var error = process.StandardError.ReadToEndAsync();
                await process.StandardInput.WriteAsync(JsonSerializer.Serialize(new { command = "batch", fault = task.Fault,
                    repetitions = task.Repetitions, checkpoint, stop }));
                process.StandardInput.Close();
                while (!process.HasExited)
                {
                    if (stoppingToken.IsCancellationRequested || !engine.IsRunning(task.Id))
                    {
                        File.WriteAllText(stop, "stop");
                        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                        try { await process.WaitForExitAsync(timeout.Token); }
                        catch (OperationCanceledException) { if (!process.HasExited) process.Kill(true); }
                        break;
                    }
                    await Task.Delay(100);
                }
                await output; await error;
                if (!stoppingToken.IsCancellationRequested)
                    engine.TaskFinished(task.Id, checkpoint, process.ExitCode == 0);
            }
            catch (Exception e)
            {
                Console.Error.WriteLine("Research worker: " + e.GetType().Name);
                if (!stoppingToken.IsCancellationRequested) engine.TaskFinished(task.Id, checkpoint, false);
            }
        }
    }
}
