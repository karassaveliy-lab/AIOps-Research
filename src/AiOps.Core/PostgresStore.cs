using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace AiOps;

// Single control-plane writer, with optimistic revision checks across restarts.
public sealed class PostgresStore
{
    readonly string connection;
    long revision;
    int auditCount;
    static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    public PostgresStore(string connection)
    {
        this.connection = connection;
        using var c = new NpgsqlConnection(connection); c.Open();
        using var stream = typeof(PostgresStore).Assembly.GetManifestResourceStream("AiOps.Core.schema.sql")
            ?? throw new InvalidOperationException("Missing schema");
        using var reader = new StreamReader(stream);
        using var cmd = new NpgsqlCommand(reader.ReadToEnd(), c); cmd.ExecuteNonQuery();
    }
    public State Load()
    {
        using var c = new NpgsqlConnection(connection); c.Open();
        using var cmd = new NpgsqlCommand("SELECT revision, payload::text FROM aiops_state WHERE id=1", c);
        using var r = cmd.ExecuteReader();
        if (!r.Read()) return new();
        revision = r.GetInt64(0);
        var state = JsonSerializer.Deserialize<State>(r.GetString(1), Json) ?? new();
        auditCount = state.Audit.Count; return state;
    }
    public void Save(State state)
    {
        using var c = new NpgsqlConnection(connection); c.Open();
        using var tx = c.BeginTransaction();
        void Execute(string sql, params (string Name, object Value)[] parameters)
        {
            using var cmd = new NpgsqlCommand(sql, c, tx);
            foreach (var (name, value) in parameters)
                if (name == "json") cmd.Parameters.AddWithValue(name, NpgsqlDbType.Jsonb, (string)value);
                else cmd.Parameters.AddWithValue(name, value);
            cmd.ExecuteNonQuery();
        }
        Execute("INSERT INTO aiops_state(id,revision,payload) VALUES(1,0,'{}') ON CONFLICT DO NOTHING");
        using (var check = new NpgsqlCommand("SELECT revision FROM aiops_state WHERE id=1 FOR UPDATE", c, tx))
            if ((long)check.ExecuteScalar()! != revision) throw new InvalidOperationException("Concurrent database writer");
        string Serialize<T>(T value) => JsonSerializer.Serialize(value, Json);
        Execute("UPDATE aiops_state SET revision=@rev,payload=@json WHERE id=1", ("rev", revision + 1), ("json", Serialize(state)));
        foreach (var t in state.Topologies)
            Execute("INSERT INTO topology_snapshot VALUES(@rev,@json) ON CONFLICT DO NOTHING", ("rev", t.Revision), ("json", Serialize(t)));
        foreach (var o in state.Observations)
            Execute("INSERT INTO observation VALUES(@cluster,@id,@time,@node,@metric,@json) ON CONFLICT DO NOTHING",
                ("cluster", o.Cluster), ("id", o.Id), ("time", o.Time.ToUniversalTime()), ("node", o.Node), ("metric", o.Metric), ("json", Serialize(o)));
        foreach (var i in state.Incidents)
            Execute("INSERT INTO incident VALUES(@id,@rev,@status,@json) ON CONFLICT(id) DO UPDATE SET revision=EXCLUDED.revision,status=EXCLUDED.status,payload=EXCLUDED.payload",
                ("id", i.Id), ("rev", i.Revision), ("status", i.Status), ("json", Serialize(i)));
        foreach (var a in state.Audit.Skip(auditCount))
            Execute("INSERT INTO audit_log(recorded_at,action,subject,detail) VALUES(@time,@action,@subject,@detail)",
                ("time", a.Time.ToUniversalTime()), ("action", a.Action), ("subject", a.Subject), ("detail", a.Detail));
        foreach (var message in state.Outbox)
            Execute("INSERT INTO outbox VALUES(@id,@ack,@json) ON CONFLICT(id) DO UPDATE SET acknowledged=EXCLUDED.acknowledged,payload=EXCLUDED.payload",
                ("id", message.Id), ("ack", message.Acknowledged), ("json", Serialize(message)));
        tx.Commit(); revision++; auditCount = state.Audit.Count;
    }
}
