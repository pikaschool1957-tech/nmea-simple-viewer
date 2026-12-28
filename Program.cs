using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.WebSockets;
using System.Text;

const string Prefix = "http://127.0.0.1:8765/";
var clients = new ConcurrentDictionary<Guid, WebSocket>();
using var cts = new CancellationTokenSource();

Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

var listener = new HttpListener();
listener.Prefixes.Add(Prefix);
listener.Start();

Console.WriteLine($"NMEA WebSocket simulator listening on ws://127.0.0.1:8765");
Console.WriteLine("Open your NMEA Visualizer HTML and click 'Connect WS'. Press Ctrl+C to stop.");

// Accept incoming WebSocket connections
_ = Task.Run(async () =>
{
    while (!cts.IsCancellationRequested)
    {
        try
        {
            var ctx = await listener.GetContextAsync();
            if (!ctx.Request.IsWebSocketRequest)
            {
                ctx.Response.StatusCode = 400;
                ctx.Response.Close();
                continue;
            }

            var wsContext = await ctx.AcceptWebSocketAsync(null);
            var id = Guid.NewGuid();
            clients[id] = wsContext.WebSocket;
            Console.WriteLine($"[+] Client connected ({clients.Count} active)");

            // Keep alive / detect disconnect
            _ = Task.Run(async () =>
            {
                var buffer = new byte[256];
                try
                {
                    while (wsContext.WebSocket.State == WebSocketState.Open && !cts.IsCancellationRequested)
                    {
                        var res = await wsContext.WebSocket.ReceiveAsync(buffer, cts.Token);
                        if (res.MessageType == WebSocketMessageType.Close) break;
                    }
                }
                catch { /* client disconnected */ }
                finally
                {
                    clients.TryRemove(id, out _);
                    try { await wsContext.WebSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "bye", CancellationToken.None); } catch { }
                    wsContext.WebSocket.Dispose();
                    Console.WriteLine($"[-] Client disconnected ({clients.Count} active)");
                }
            });
        }
        catch (Exception) when (cts.IsCancellationRequested) { break; }
        catch (Exception ex)
        {
            Console.WriteLine($"Accept error: {ex.Message}");
        }
    }
});

// Simulation loop (1 Hz)
double centerLat = 32.0853;
double centerLon = 34.7818;
double radiusDeg = 0.0045; // ~500m loop
double angle = 0;
int tick = 0;

while (!cts.IsCancellationRequested)
{
    try
    {
        var now = DateTime.UtcNow;
        var utcTime = now.ToString("HHmmss.00", CultureInfo.InvariantCulture);
        var utcDate = now.ToString("ddMMyy", CultureInfo.InvariantCulture);

        // Simulate periodic stop (below 1 kn) every 25 ticks for 5 seconds
        bool isStopped = (tick % 25) is >= 18 and < 23;
        double speedKnots = isStopped ? 0.2 : 12.0 + 18.0 * (0.5 + 0.5 * Math.Sin(tick * 0.25));
        double step = isStopped ? 0.0 : 0.06;

        double prevLat = centerLat + radiusDeg * Math.Sin(angle);
        double prevLon = centerLon + radiusDeg * Math.Cos(angle);
        angle += step;
        double lat = centerLat + radiusDeg * Math.Sin(angle);
        double lon = centerLon + radiusDeg * Math.Cos(angle);

        double cog = isStopped ? 90.0 : BearingDegrees(prevLat, prevLon, lat, lon);
        double alt = 28.0 + 8.0 * Math.Sin(tick * 0.12);

        // Vary HDOP (0.9 .. 7.2) and satellite count (3 .. 10)
        double hdop = 1.0 + 3.1 * (0.5 + 0.5 * Math.Sin(tick * 0.18)) + (tick % 30 > 24 ? 3.0 : 0.0);
        int satsUsed = Math.Clamp((int)Math.Round(10 - hdop), 3, 10);

        var activeIds = Enumerable.Range(1, satsUsed).Select(i => i.ToString("00")).ToArray();
        var gsaSlots = string.Join(",", activeIds.Concat(Enumerable.Repeat("", 12 - activeIds.Length)));

        var sentences = new List<string>
        {
            BuildNmea($"GPGGA,{utcTime},{ToNmeaLat(lat)},{ToNmeaLon(lon)},1,{satsUsed:00},{hdop:0.0},{alt:0.0},M,17.0,M,,"),
            BuildNmea($"GPRMC,{utcTime},A,{ToNmeaLat(lat)},{ToNmeaLon(lon)},{speedKnots:0.0},{cog:0.0},{utcDate},,,A"),
            BuildNmea($"GPVTG,{cog:0.0},T,,M,{speedKnots:0.0},N,{speedKnots * 1.852:0.0},K,A"),
            BuildNmea($"GPGSA,A,3,{gsaSlots},{hdop + 0.5:0.0},{hdop:0.0},{hdop + 0.3:0.0}")
        };

        // 8 simulated visible satellites (2 GSV sentences)
        var sats = new[]
        {
            (id: 1, el: 68, az: (20 + tick) % 360, snr: 42),
            (id: 2, el: 52, az: (110 + tick) % 360, snr: 38),
            (id: 3, el: 44, az: (200 + tick) % 360, snr: 31),
            (id: 4, el: 35, az: (290 + tick) % 360, snr: 25),
            (id: 5, el: 60, az: (65 + tick) % 360, snr: 44),
            (id: 6, el: 28, az: (155 + tick) % 360, snr: 19),
            (id: 7, el: 18, az: (245 + tick) % 360, snr: 28),
            (id: 8, el: 75, az: (335 + tick) % 360, snr: 46)
        };

        sentences.Add(BuildNmea($"GPGSV,2,1,08," + string.Join(",", sats.Take(4).Select(s => $"{s.id:00},{s.el:00},{s.az:000},{s.snr:00}"))));
        sentences.Add(BuildNmea($"GPGSV,2,2,08," + string.Join(",", sats.Skip(4).Select(s => $"{s.id:00},{s.el:00},{s.az:000},{s.snr:00}"))));

        var payload = Encoding.ASCII.GetBytes(string.Join("\r\n", sentences) + "\r\n");

        foreach (var (id, ws) in clients)
        {
            if (ws.State != WebSocketState.Open) continue;
            try
            {
                await ws.SendAsync(payload, WebSocketMessageType.Text, true, cts.Token);
            }
            catch
            {
                clients.TryRemove(id, out _);
            }
        }

        if (clients.Count > 0)
        {
            Console.Write($"\rTick {tick:000} | Pos {lat:0.00000},{lon:0.00000} | Spd {speedKnots:0.0} kn | COG {cog:000}° | HDOP {hdop:0.0} | Sats {satsUsed}   ");
        }

        tick++;
        await Task.Delay(1000, cts.Token);
    }
    catch (OperationCanceledException)
    {
        break;
    }
}

listener.Stop();
Console.WriteLine("\nServer stopped.");

static string BuildNmea(string body)
{
    int checksum = 0;
    foreach (char c in body) checksum ^= c;
    return $"${body}*{checksum:X2}";
}

static string ToNmeaLat(double lat)
{
    var hemi = lat >= 0 ? "N" : "S";
    var abs = Math.Abs(lat);
    int deg = (int)abs;
    double min = (abs - deg) * 60.0;
    return $"{deg:00}{min:00.0000},{hemi}";
}

static string ToNmeaLon(double lon)
{
    var hemi = lon >= 0 ? "E" : "W";
    var abs = Math.Abs(lon);
    int deg = (int)abs;
    double min = (abs - deg) * 60.0;
    return $"{deg:000}{min:00.0000},{hemi}";
}

static double BearingDegrees(double lat1, double lon1, double lat2, double lon2)
{
    static double Rad(double d) => d * Math.PI / 180.0;
    double dLon = Rad(lon2 - lon1);
    double y = Math.Sin(dLon) * Math.Cos(Rad(lat2));
    double x = Math.Cos(Rad(lat1)) * Math.Sin(Rad(lat2)) -
               Math.Sin(Rad(lat1)) * Math.Cos(Rad(lat2)) * Math.Cos(dLon);
    return (Math.Atan2(y, x) * 180.0 / Math.PI + 360.0) % 360.0;
}
