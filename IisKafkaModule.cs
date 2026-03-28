using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using System.Web;
using Confluent.Kafka;

/// <summary>
/// IIS HttpModule - 요청 완료 시 Kafka로 로그 전송 (파일 I/O 없음)
/// </summary>
public class IisKafkaModule : IHttpModule
{
    // Kafka Producer는 스레드 안전 → static으로 공유
    private static readonly IProducer<Null, string> _producer;
    private const string TOPIC = "iis-logs-raw";

    static IisKafkaModule()
    {
        var config = new ProducerConfig
        {
            BootstrapServers = "localhost:9092",

            // 성능 튜닝 (배치 전송)
            BatchSize         = 65536,      // 64KB 배치
            LingerMs          = 10,         // 10ms 대기 후 배치 전송
            CompressionType   = CompressionType.Snappy,

            // 안정성
            Acks              = Acks.Leader, // Leader ack만 (속도 우선)
            MessageTimeoutMs  = 5000,
        };

        _producer = new ProducerBuilder<Null, string>(config).Build();
    }

    public void Init(HttpApplication context)
    {
        // 요청 완료 시점에 후킹
        context.EndRequest += OnEndRequest;
    }

    private void OnEndRequest(object sender, EventArgs e)
    {
        var app = (HttpApplication)sender;
        var ctx = app.Context;
        var req = ctx.Request;
        var res = ctx.Response;

        // 응답시간 계산
        var duration = (int)(DateTime.UtcNow - ctx.Timestamp.ToUniversalTime()).TotalMilliseconds;

        var log = new Dictionary<string, object>
        {
            ["timestamp"]  = ctx.Timestamp.ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss"),
            ["method"]     = req.HttpMethod,
            ["uri"]        = req.Url.AbsolutePath,
            ["status"]     = res.StatusCode,
            ["time_taken"] = duration,
            ["client_ip"]  = GetClientIp(req),
            ["server_ip"]  = req.ServerVariables["LOCAL_ADDR"] ?? "",
            ["user_agent"] = req.UserAgent ?? "",
            ["bytes_sent"] = res.Headers["Content-Length"] != null
                             ? int.Parse(res.Headers["Content-Length"])
                             : 0,
        };

        var json = JsonSerializer.Serialize(log);

        // 비동기 전송 (요청 처리 블로킹 없음)
        _ = SendAsync(json);
    }

    private static async Task SendAsync(string message)
    {
        try
        {
            await _producer.ProduceAsync(TOPIC, new Message<Null, string>
            {
                Value = message
            });
        }
        catch (Exception ex)
        {
            // Kafka 전송 실패 시 조용히 무시 (서비스 영향 최소화)
            // 필요 시 로컬 파일 fallback 또는 Windows EventLog 기록
            System.Diagnostics.EventLog.WriteEntry(
                "IisKafkaModule",
                $"Kafka send failed: {ex.Message}",
                System.Diagnostics.EventLogEntryType.Warning
            );
        }
    }

    private static string GetClientIp(HttpRequest req)
    {
        // 프록시/로드밸런서 뒤에 있을 경우 실제 IP 추출
        return req.Headers["X-Forwarded-For"]
            ?? req.Headers["X-Real-IP"]
            ?? req.UserHostAddress
            ?? "";
    }

    public void Dispose()
    {
        // IIS 종료 시 producer flush
        _producer?.Flush(TimeSpan.FromSeconds(5));
        _producer?.Dispose();
    }
}
