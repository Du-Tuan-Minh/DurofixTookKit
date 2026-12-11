namespace DurofixToolKit.Models;

public sealed record TighteningResult(
    long ReceiveSequence,
    DateTimeOffset PcReceivedAt,
    DateTime ToolTimestamp,
    string IP,
    int Port,
    string? ControllerName,
    string? CellId,
    string? ChannelId,
    string JobId,
    string ParameterSetId,
    uint TighteningId,
    decimal Torque,
    int Angle,
    int TighteningStatus,
    int TorqueStatus,
    int AngleStatus,
    int MidRevision,
    string? TorqueUnit = null)
{
    public ToolEndpoint Endpoint => new(IP, Port);

    public string TorqueDisplay => TorqueUnit is null
        ? Torque.ToString(System.Globalization.CultureInfo.CurrentCulture)
        : $"{Torque.ToString(System.Globalization.CultureInfo.CurrentCulture)} {TorqueUnit}";
}
