namespace TcpWhoami;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly Configurations _configurations;

    public Worker(ILogger<Worker> logger, IConfiguration configuration)
    {
        _logger = logger;
        _configurations = configuration.GetSection("Configurations").Get<Configurations>()!;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogWarning("App version: {version}", Assembly.GetExecutingAssembly().GetName().Version?.ToString());

        var port = _configurations.Port;
        var listener = new TcpListener(IPAddress.Any, port);

        listener.Start();
        _logger.LogInformation("TCP Server listening on port {port}...", port);
        while (!stoppingToken.IsCancellationRequested)
        {
            TcpClient client = await listener.AcceptTcpClientAsync(stoppingToken);
            var endpoint = (IPEndPoint)client.Client.RemoteEndPoint!;
            string clientIp = endpoint.Address.ToString();

            _logger.LogWarning("Client connected: {clientIp}", clientIp);

            var stream = client.GetStream();
            byte[] welcome = Encoding.UTF8.GetBytes($"Your IP is: {clientIp}\n");
            await stream.WriteAsync(welcome, stoppingToken);

            _ = Task.Run(() => HandleClient(client, stoppingToken), stoppingToken);
        }
    }

    private async Task HandleClient(TcpClient client, CancellationToken stoppingToken)
    {
        using var stream = client.GetStream();
        byte[] buffer = new byte[1024];
        var sb = new StringBuilder();

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                int bytesRead = await stream.ReadAsync(buffer, 0, buffer.Length, stoppingToken);

                if (bytesRead == 0)
                {
                    _logger.LogInformation("Client disconnected.");
                    break;
                }

                string chunk = Encoding.UTF8.GetString(buffer, 0, bytesRead);
                sb.Append(chunk);

                if (chunk.Contains('\n'))
                {
                    string message = sb.ToString().TrimEnd('\r', '\n');

                    _logger.LogInformation("Received: {message}", message);

                    byte[] reply = Encoding.UTF8.GetBytes(message + "\n");
                    await stream.WriteAsync(reply, stoppingToken);

                    _logger.LogWarning("Reply sent - disconnecting client.");

                    client.Close();
                    return;
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogError("Client error: {ex.Message}", ex.Message);
        }
        finally
        {
            client.Close();
        }
    }
}
