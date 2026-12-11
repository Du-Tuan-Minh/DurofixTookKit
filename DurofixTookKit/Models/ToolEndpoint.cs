using System.Net;

namespace DurofixToolKit.Models;

public sealed record ToolEndpoint
{
    public ToolEndpoint(string host, int port)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new ArgumentException("Host cannot be blank.", nameof(host));
        }

        if (port is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(port), "Port must be between 1 and 65535.");
        }

        var trimmedHost = host.Trim();
        Host = IPAddress.TryParse(trimmedHost, out var address)
            ? address.ToString()
            : trimmedHost.ToLowerInvariant();
        Port = port;
    }

    public string Host { get; }

    public int Port { get; }

    public override string ToString() => $"{Host}:{Port}";
}
