using System.Buffers;
using System.Text.Json;
using System.Text.Encodings.Web;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Zebecto.LogIngestion.Worker.Health;

/// <summary>
/// Writes a health report as JSON (the default writer only returns "Healthy"/"Unhealthy" as plain text):
/// <code>
/// { "status": "Healthy", "totalDuration": "00:00:00.012",
///   "checks": { "database": { "status": "Healthy", "description": null, "duration": "…", "data": { } } } }
/// </code>
/// </summary>
internal static class HealthResponseWriter
{
    // Relaxed escaping keeps timestamps readable ("+00:00" instead of "\u002B00:00"). Safe here: the output is
    // served as application/json and never embedded in HTML.
    private static readonly JsonWriterOptions WriterOptions = new()
    {
        Indented = true,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    public static async Task WriteAsync(HttpContext context, HealthReport report)
    {
        context.Response.ContentType = "application/json; charset=utf-8";

        // Build the JSON in memory, then write it asynchronously: Kestrel forbids synchronous I/O, and
        // JsonSerializer.Serialize(Utf8JsonWriter, ...) flushes the writer synchronously.
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer, WriterOptions))
        {
            Write(writer, report);
        }

        await context.Response.Body.WriteAsync(buffer.WrittenMemory, context.RequestAborted).ConfigureAwait(false);
    }

    private static void Write(Utf8JsonWriter writer, HealthReport report)
    {
        writer.WriteStartObject();
        writer.WriteString("status", report.Status.ToString());
        writer.WriteString("totalDuration", report.TotalDuration.ToString());

        writer.WriteStartObject("checks");
        foreach (var (name, entry) in report.Entries)
        {
            writer.WriteStartObject(name);
            writer.WriteString("status", entry.Status.ToString());
            // Exception details are intentionally limited to the message: this endpoint is unauthenticated.
            writer.WriteString("description", entry.Description ?? entry.Exception?.Message);
            writer.WriteString("duration", entry.Duration.ToString());

            writer.WriteStartObject("data");
            foreach (var (key, value) in entry.Data)
            {
                writer.WritePropertyName(key);
                JsonSerializer.Serialize(writer, value, value?.GetType() ?? typeof(object));
            }

            writer.WriteEndObject();
            writer.WriteEndObject();
        }

        writer.WriteEndObject();
        writer.WriteEndObject();
    }
}
