namespace DurofixToolKit.Sessions;

// Connection Exception 
public sealed class OpenProtocolCommandException : Exception
{
    public OpenProtocolCommandException(int commandMid, int errorCode, string description)
        : base($"MID {commandMid:0000} was rejected with error {errorCode:00}: {description}")
    {
        CommandMid = commandMid;
        ErrorCode = errorCode;
    }

    public int CommandMid { get; }

    public int ErrorCode { get; }
}

// Timeout Exception 
public sealed class OpenProtocolCommandTimeoutException : TimeoutException
{
    public OpenProtocolCommandTimeoutException(int commandMid, TimeSpan timeout)
        : base($"MID {commandMid:0000} did not receive its expected response within {timeout}.")
    {
        CommandMid = commandMid;
        Timeout = timeout;
    }

    public int CommandMid { get; }

    public TimeSpan Timeout { get; }
}
