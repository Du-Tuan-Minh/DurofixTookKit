using System.IO;
using System.Net.Sockets;
using System.Text;
using DurofixToolKit.Infrastructure;
using DurofixToolKit.Models;
using DurofixToolKit.Protocol;
using DurofixToolKit.Protocol.Messages;
using DurofixToolKit.Services;
using DurofixToolKit.Strategies;

namespace DurofixToolKit.Sessions;

public sealed class ToolSession : ObservableObject, IToolSession
{
    private const int ReceiveBufferSize = 8192;
    private static long s_resultReceiveSequence;

    private readonly ISettingsService _settingsService;
    private readonly TimeProvider _timeProvider;
    private readonly IDiagnosticLogService _diagnosticLog;
    private readonly OpenProtocolEncoder _encoder = new();
    private readonly OpenProtocolMessageCodec _messageCodec = new();
    private readonly OpenProtocolStreamDecoder _streamDecoder;
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
    private readonly SemaphoreSlim _sendGate = new(1, 1);
    private readonly ToolCommandQueue _commandQueue;
    private TcpClient? _tcpClient;
    private NetworkStream? _networkStream;
    private CancellationTokenSource? _connectionCancellation;
    private Task? _receiveLoopTask;
    private Task? _maintenanceLoopTask;
    private ToolSessionState _state = ToolSessionState.Disconnected;
    private string? _lastError;
    private DateTimeOffset _protocolLastExchange;
    private DateTimeOffset _businessLastActivity;
    private DateTimeOffset? _lastResultAt;
    private string? _selectedProgramId;
    private ProgramKind? _selectedProgramKind;
    private ProgramSelectionState _programSelectionState;
    private bool _isAwaitingKeepAliveResponse;
    private bool _isTighteningResultSubscribed;
    private long _protocolLastExchangeTimestamp;
    private long _businessLastActivityTimestamp;
    private long _keepAliveSentTimestamp;
    private readonly HashSet<LastTighteningResultMessage> _receivedTighteningResults = [];
    private readonly object _reconnectSync = new();
    private CancellationTokenSource? _reconnectCancellation;
    private Task? _reconnectLoopTask;
    private int _reconnectAttemptCount;
    private DateTimeOffset? _nextReconnectAt;
    private bool _stopRequested;
    private string? _lastAcceptedProgramId;
    private ProgramKind? _lastAcceptedProgramKind;
    private bool _disposed;

    public ToolSession(
        ToolEndpoint endpoint,
        ISettingsService settingsService,
        TimeProvider timeProvider,
        IDiagnosticLogService diagnosticLog)
    {
        Endpoint = endpoint;
        _settingsService = settingsService;
        _timeProvider = timeProvider;
        _diagnosticLog = diagnosticLog;
        _streamDecoder = new OpenProtocolStreamDecoder(_encoder);
        _commandQueue = new ToolCommandQueue(SendMessageAsync);
        _commandQueue.PendingCommandChanged += HandlePendingCommandChanged;
        _settingsService.SettingsChanged += HandleSettingsChanged;

        var now = _timeProvider.GetUtcNow();
        var timestamp = _timeProvider.GetTimestamp();
        _protocolLastExchange = now;
        _businessLastActivity = now;
        _protocolLastExchangeTimestamp = timestamp;
        _businessLastActivityTimestamp = timestamp;
    }

    public event EventHandler<OpenProtocolMessageReceivedEventArgs>? MessageReceived;

    public ToolEndpoint Endpoint { get; }

    public ToolSessionState State
    {
        get => _state;
        private set => SetProperty(ref _state, value);
    }

    public string? LastError
    {
        get => _lastError;
        private set
        {
            if (SetProperty(ref _lastError, value) && !string.IsNullOrWhiteSpace(value))
                _diagnosticLog.Error(Endpoint, $"LastError updated | {value}");
        }
    }

    public int? PendingCommandMid => _commandQueue.PendingMid;

    public DateTimeOffset ProtocolLastExchange
    {
        get => _protocolLastExchange;
        private set => SetProperty(ref _protocolLastExchange, value);
    }

    public DateTimeOffset BusinessLastActivity
    {
        get => _businessLastActivity;
        private set => SetProperty(ref _businessLastActivity, value);
    }

    public DateTimeOffset? LastResultAt
    {
        get => _lastResultAt;
        private set => SetProperty(ref _lastResultAt, value);
    }

    public DateTimeOffset BusinessTimeoutExpiresAt =>
        BusinessLastActivity + _settingsService.Current.BusinessInactivityTimeout;

    public string? SelectedProgramId
    {
        get => _selectedProgramId;
        private set => SetProperty(ref _selectedProgramId, value);
    }

    public ProgramKind? SelectedProgramKind
    {
        get => _selectedProgramKind;
        private set => SetProperty(ref _selectedProgramKind, value);
    }

    public ProgramSelectionState ProgramSelectionState
    {
        get => _programSelectionState;
        private set => SetProperty(ref _programSelectionState, value);
    }

    public bool IsAwaitingKeepAliveResponse
    {
        get => _isAwaitingKeepAliveResponse;
        private set => SetProperty(ref _isAwaitingKeepAliveResponse, value);
    }

    public bool IsTighteningResultSubscribed
    {
        get => _isTighteningResultSubscribed;
        private set => SetProperty(ref _isTighteningResultSubscribed, value);
    }

    public int ReconnectAttemptCount
    {
        get => _reconnectAttemptCount;
        private set => SetProperty(ref _reconnectAttemptCount, value);
    }

    public DateTimeOffset? NextReconnectAt
    {
        get => _nextReconnectAt;
        private set => SetProperty(ref _nextReconnectAt, value);
    }

    public Task StartAsync(CancellationToken cancellationToken) =>
        StartAsync(
            subscribeToTighteningResults: true,
            resetBusinessTimeout: true,
            cancellationToken);

    private async Task StartAsync(
        bool subscribeToTighteningResults,
        bool resetBusinessTimeout,
        CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        _stopRequested = false;
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            _diagnosticLog.Info(
                Endpoint,
                $"Start requested | State={State} | SubscribeResults={subscribeToTighteningResults} | " +
                $"ResultRevision={_settingsService.Current.TighteningResultRevision} | " +
                $"ResetBusinessTimeout={resetBusinessTimeout}");
            if (resetBusinessTimeout)
                MarkBusinessActivity();
            if (State == ToolSessionState.Ready)
            {
                if (subscribeToTighteningResults && !_isTighteningResultSubscribed)
                {
                    State = ToolSessionState.Subscribing;
                    var response = await ExecuteCommandAsync(
                        new LastTighteningResultSubscribeMessage(
                            _settingsService.Current.TighteningResultRevision,
                            NoAck: false),
                        cancellationToken).ConfigureAwait(false);
                    ThrowIfCommandRejected(response);
                    IsTighteningResultSubscribed = true;
                    State = ToolSessionState.Ready;
                }
                return;
            }

            await CloseTransportAsync(waitForReceiveLoop: true).ConfigureAwait(false);
            _commandQueue.Reset();
            _streamDecoder.Reset();
            _receivedTighteningResults.Clear();
            LastError = null;
            IsAwaitingKeepAliveResponse = false;
            IsTighteningResultSubscribed = false;
            State = ToolSessionState.Connecting;

            _connectionCancellation = new CancellationTokenSource();
            _tcpClient = new TcpClient();

            using var connectCancellation = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                _connectionCancellation.Token);
            connectCancellation.CancelAfter(_settingsService.Current.ConnectTimeout);

            await _tcpClient.ConnectAsync(
                Endpoint.Host,
                Endpoint.Port,
                connectCancellation.Token).ConfigureAwait(false);

            _diagnosticLog.Info(Endpoint, "TCP connected");

            _networkStream = _tcpClient.GetStream();
            MarkProtocolActivity();
            _receiveLoopTask = ReceiveLoopAsync(_networkStream, _connectionCancellation.Token);

            using var startupCancellation = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                _connectionCancellation.Token);

            State = ToolSessionState.StartingCommunication;
            var startResponse = await ExecuteCommandAsync(
                new CommunicationStartMessage(_settingsService.Current.CommunicationStartRevision),
                startupCancellation.Token).ConfigureAwait(false);
            ThrowIfCommandRejected(startResponse);

            if (subscribeToTighteningResults)
            {
                State = ToolSessionState.Subscribing;
                var subscribeResponse = await ExecuteCommandAsync(
                    new LastTighteningResultSubscribeMessage(
                        _settingsService.Current.TighteningResultRevision,
                        NoAck: false),
                    startupCancellation.Token).ConfigureAwait(false);
                ThrowIfCommandRejected(subscribeResponse);
                IsTighteningResultSubscribed = true;
            }

            State = ToolSessionState.Ready;
            _diagnosticLog.Info(
                Endpoint,
                $"Session Ready | TighteningSubscription={_isTighteningResultSubscribed}");
            _maintenanceLoopTask = MaintenanceLoopAsync(_connectionCancellation.Token);
        }
        catch (OpenProtocolCommandTimeoutException exception)
            when (State == ToolSessionState.Subscribing && _networkStream is not null)
        {
            LastError = exception.Message +
                " Connection remains open; subscription state is unconfirmed.";
            _diagnosticLog.Error(
                Endpoint,
                "MID 0060 response timeout; keeping TCP open and continuing with unconfirmed subscription",
                exception);
            IsTighteningResultSubscribed = true;
            State = ToolSessionState.Ready;
            _maintenanceLoopTask ??= MaintenanceLoopAsync(_connectionCancellation!.Token);
        }
        catch (OpenProtocolCommandTimeoutException exception)
        {
            _diagnosticLog.Error(
                Endpoint,
                $"Start command timeout | State={State}; TCP remains open",
                exception);
            LastError = exception.Message + " TCP connection remains open.";
            State = ToolSessionState.Faulted;
            _maintenanceLoopTask ??= MaintenanceLoopAsync(_connectionCancellation!.Token);
            ScheduleReconnect(exception);
            throw;
        }
        catch (Exception exception)
        {
            _diagnosticLog.Error(Endpoint, $"Start failed | State={State}", exception);
            LastError = exception.Message;
            State = ToolSessionState.Faulted;
            _commandQueue.FailPending(exception);
            await CloseTransportAsync(waitForReceiveLoop: true).ConfigureAwait(false);
            ScheduleReconnect(exception);
            throw;
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _stopRequested = true;
        CancellationTokenSource? reconnectCancellation;
        lock (_reconnectSync)
            reconnectCancellation = _reconnectCancellation;
        reconnectCancellation?.Cancel();
        _connectionCancellation?.Cancel();
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            if (State == ToolSessionState.Disconnected && _tcpClient is null)
            {
                return;
            }

            State = ToolSessionState.Closing;
            _commandQueue.FailPending(new OperationCanceledException("Tool session is closing."));
            await CloseTransportAsync(waitForReceiveLoop: true).ConfigureAwait(false);
            IsAwaitingKeepAliveResponse = false;
            State = ToolSessionState.Disconnected;
            NextReconnectAt = null;
            ReconnectAttemptCount = 0;
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    public async Task SelectProgramAsync(
        string programId,
        IProgramSelectionStrategy strategy,
        CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(strategy);
        strategy.Validate(programId);

        await StartAsync(cancellationToken).ConfigureAwait(false);

        var command = strategy.CreateSelectionMessage(programId);
        IOpenProtocolMessage response;
        try
        {
            response = await ExecuteCommandAsync(command, cancellationToken).ConfigureAwait(false);
        }
        catch (OpenProtocolCommandTimeoutException exception)
        {
            _diagnosticLog.Error(
                Endpoint,
                $"Program selection response timeout; keeping TCP open | Kind={strategy.ProgramKind} | " +
                $"Program={programId} | MID={command.Mid:0000}",
                exception);
            ProgramSelectionState = ProgramSelectionState.TimedOut;
            LastError = $"{Endpoint} | {strategy.ProgramKind} | Program ID {programId} | " +
                        $"MID {command.Mid:0000}: {exception.Message} TCP connection remains open.";
            State = ToolSessionState.Ready;
            throw;
        }
        catch (Exception exception)
        {
            _diagnosticLog.Error(
                Endpoint,
                $"Program selection failed | Kind={strategy.ProgramKind} | Program={programId} | MID={command.Mid:0000}",
                exception);
            ProgramSelectionState = ProgramSelectionState.Rejected;
            LastError = $"{Endpoint} | {strategy.ProgramKind} | Program ID {programId} | " +
                        $"MID {command.Mid:0000}: {exception.Message}";
            State = ToolSessionState.Faulted;
            _connectionCancellation?.Cancel();
            if (exception is SocketException or IOException)
                ScheduleReconnect(exception);
            throw;
        }

        if (response is CommandErrorMessage error)
        {
            ProgramSelectionState = ProgramSelectionState.Rejected;
            var selectionException = new ProgramSelectionException(
                Endpoint,
                strategy.ProgramKind,
                programId,
                command.Mid,
                error.ErrorCode);
            LastError = selectionException.Message;
            throw selectionException;
        }

        ProgramSelectionState = ProgramSelectionState.Accepted;
        _lastAcceptedProgramId = programId;
        _lastAcceptedProgramKind = strategy.ProgramKind;
        LastError = null;
    }

    public async Task SetToolEnabledAsync(bool enabled, CancellationToken cancellationToken)
    {
        await StartAsync(subscribeToTighteningResults: false, resetBusinessTimeout: false, cancellationToken)
            .ConfigureAwait(false);
        var command = enabled ? (IOpenProtocolMessage)new EnableToolMessage() : new DisableToolMessage();
        var response = await ExecuteCommandAsync(command, cancellationToken).ConfigureAwait(false);
        ThrowIfCommandRejected(response);
        LastError = null;
        _diagnosticLog.Info(Endpoint, $"Tool {(enabled ? "enabled" : "disabled")} | MID={command.Mid:0000}");
    }

    public async Task SetTighteningResultSubscriptionAsync(
        bool subscribe,
        int revision,
        CancellationToken cancellationToken)
    {
        if (revision is not (1 or 999))
            throw new ArgumentOutOfRangeException(nameof(revision), "MID 0061 revision must be 1 or 999.");

        await StartAsync(subscribeToTighteningResults: false, resetBusinessTimeout: false, cancellationToken)
            .ConfigureAwait(false);
        var command = subscribe
            ? (IOpenProtocolMessage)new LastTighteningResultSubscribeMessage(revision, NoAck: false)
            : new LastTighteningResultUnsubscribeMessage();
        var response = await ExecuteCommandAsync(command, cancellationToken).ConfigureAwait(false);
        ThrowIfCommandRejected(response);
        IsTighteningResultSubscribed = subscribe;
        LastError = null;
        _diagnosticLog.Info(Endpoint, $"Tightening result {(subscribe ? "subscribed" : "unsubscribed")} | MID={command.Mid:0000} | Revision={revision}");
    }

    public async Task<JobDeselectionResult> DisableJobAsync(
        IJobDeselectionStrategy strategy,
        bool requiresTighteningSubscription,
        CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(strategy);
        try
        {
            await StartAsync(
                requiresTighteningSubscription,
                resetBusinessTimeout: true,
                cancellationToken).ConfigureAwait(false);

            if (!strategy.IsVerified)
            {
                LastError = "Disable Job chưa được xác minh cho firmware này";
                return new JobDeselectionResult(JobDeselectionOutcome.Unsupported, LastError);
            }

            int? acceptedMid = null;
            foreach (var message in strategy.CreateMessages())
            {
                var response = await ExecuteCommandAsync(message, cancellationToken).ConfigureAwait(false);
                if (response is CommandErrorMessage error)
                {
                    LastError = $"Disable Job failed: MID {message.Mid:0000}, error {error.ErrorCode:00} - {error.Description}";
                    return new JobDeselectionResult(
                        JobDeselectionOutcome.Failed, LastError, message.Mid, error.ErrorCode);
                }
                acceptedMid = message.Mid;
            }

            if (strategy.CommandAcceptanceVerifiesDeselection)
            {
                SelectedProgramId = null;
                SelectedProgramKind = null;
                ProgramSelectionState = ProgramSelectionState.None;
                LastError = null;
                return new JobDeselectionResult(
                    JobDeselectionOutcome.Verified,
                    "Disable Job accepted and deselection is verified by the controller profile.",
                    acceptedMid);
            }

            LastError = "Command accepted, but the deselected state has not been verified.";
            return new JobDeselectionResult(JobDeselectionOutcome.Accepted, LastError, acceptedMid);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            LastError = exception.Message;
            return new JobDeselectionResult(JobDeselectionOutcome.Failed, exception.Message);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        await StopAsync(CancellationToken.None).ConfigureAwait(false);
        Task? reconnectLoop;
        lock (_reconnectSync)
            reconnectLoop = _reconnectLoopTask;
        if (reconnectLoop is not null)
        {
            try { await reconnectLoop.ConfigureAwait(false); }
            catch (OperationCanceledException) { }
        }
        _disposed = true;
        _commandQueue.PendingCommandChanged -= HandlePendingCommandChanged;
        _settingsService.SettingsChanged -= HandleSettingsChanged;
        _commandQueue.Dispose();
        _sendGate.Dispose();
        _lifecycleGate.Dispose();
    }

    private async Task<IOpenProtocolMessage> ExecuteCommandAsync(
        IOpenProtocolMessage command,
        CancellationToken cancellationToken)
    {
        return await _commandQueue.EnqueueAsync(
            command,
            response => IsExpectedResponse(command, response),
            _settingsService.Current.CommandTimeout,
            cancellationToken).ConfigureAwait(false);
    }

    private static bool IsExpectedResponse(
        IOpenProtocolMessage command,
        IOpenProtocolMessage response)
    {
        if (command.Mid == 1)
        {
            return response is CommunicationStartAcknowledgementMessage or
                CommandErrorMessage { FailedMid: 1 };
        }

        return response is CommandAcceptedMessage accepted && accepted.AcceptedMid == command.Mid ||
               response is CommandErrorMessage error && error.FailedMid == command.Mid;
    }

    private async Task SendMessageAsync(
        IOpenProtocolMessage message,
        CancellationToken cancellationToken)
    {
        var stream = _networkStream ??
            throw new InvalidOperationException("Tool session is not connected.");
        var frame = _messageCodec.CreateFrame(message);
        var bytes = _encoder.Encode(frame);

        await _sendGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _diagnosticLog.Frame(Endpoint, "TX", frame, bytes);
            await stream.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
            _diagnosticLog.Info(Endpoint, $"TX completed | MID={message.Mid:0000} | Bytes={bytes.Length}");
            MarkProtocolActivity();

            switch (message)
            {
                case SelectJobMessage selectJob:
                    SelectedProgramKind = ProgramKind.Job;
                    SelectedProgramId = selectJob.JobId;
                    ProgramSelectionState = ProgramSelectionState.Pending;
                    MarkBusinessActivity();
                    break;
                case SelectParameterSetMessage selectParameterSet:
                    SelectedProgramKind = ProgramKind.ParameterSet;
                    SelectedProgramId = selectParameterSet.ParameterSetId;
                    ProgramSelectionState = ProgramSelectionState.Pending;
                    MarkBusinessActivity();
                    break;
                case KeepAliveMessage:
                    IsAwaitingKeepAliveResponse = true;
                    _keepAliveSentTimestamp = _timeProvider.GetTimestamp();
                    break;
            }
        }
        finally
        {
            _sendGate.Release();
        }
    }

    private async Task ReceiveLoopAsync(NetworkStream stream, CancellationToken cancellationToken)
    {
        var receiveBuffer = new byte[ReceiveBufferSize];

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var bytesRead = await stream.ReadAsync(receiveBuffer, cancellationToken).ConfigureAwait(false);
                if (bytesRead == 0)
                {
                    throw new IOException("Controller closed the TCP connection.");
                }

                IReadOnlyList<OpenProtocolFrame> frames;
                try
                {
                    frames = _streamDecoder.Append(receiveBuffer.AsSpan(0, bytesRead));
                }
                catch (Exception exception)
                {
                    var failedChunk = receiveBuffer.AsSpan(0, bytesRead);
                    _diagnosticLog.Error(
                        Endpoint,
                        $"RX decode failed | Bytes={bytesRead} | " +
                        $"ASCII=\"{EscapeReceivedBytes(failedChunk)}\" | HEX={Convert.ToHexString(failedChunk)}",
                        exception);
                    throw;
                }
                _diagnosticLog.Info(Endpoint, $"RX chunk | Bytes={bytesRead} | CompleteFrames={frames.Count}");
                foreach (var frame in frames)
                {
                    _diagnosticLog.Frame(Endpoint, "RX", frame, _encoder.Encode(frame));
                    MarkProtocolActivity();
                    var message = _messageCodec.Parse(frame);
                    var receivedAt = _timeProvider.GetUtcNow();
                    var receiveSequence = message is LastTighteningResultMessage
                        ? Interlocked.Increment(ref s_resultReceiveSequence)
                        : 0;
                    var isDuplicate = UpdateMessageState(message, receivedAt);
                    var matchedPendingCommand = _commandQueue.TryHandleResponse(message);
                    if (message is CommandAcceptedMessage or CommandErrorMessage)
                    {
                        _diagnosticLog.Info(
                            Endpoint,
                            $"Command response correlation | MID={message.Mid:0000} | " +
                            $"MatchedPending={matchedPendingCommand} | PendingNow={PendingCommandMid?.ToString("0000") ?? "none"}");
                    }

                    if (message is LastTighteningResultMessage)
                    {
                        await SendMessageAsync(
                            new LastTighteningResultAcknowledgementMessage(),
                            cancellationToken).ConfigureAwait(false);
                    }

                    MessageReceived?.Invoke(
                        this,
                        new OpenProtocolMessageReceivedEventArgs(
                            message,
                            receivedAt,
                            isDuplicate,
                            receiveSequence));
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            _diagnosticLog.Error(Endpoint, $"Receive loop failed | State={State}", exception);
            LastError = exception.Message;
            _commandQueue.FailPending(exception);
            _connectionCancellation?.Cancel();
            if (State != ToolSessionState.Closing)
            {
                State = ToolSessionState.Faulted;
                ScheduleReconnect(exception);
            }
        }
        finally
        {
            stream.Dispose();
        }
    }

    private bool UpdateMessageState(IOpenProtocolMessage message, DateTimeOffset receivedAt)
    {
        var isDuplicate = false;
        switch (message)
        {
            case LastTighteningResultMessage result:
                // Some Durofix firmware/simulators reuse Tightening ID across
                // distinct cycles. Record equality identifies a true retransmission
                // while allowing the same ID with a new timestamp/counter/result.
                isDuplicate = !_receivedTighteningResults.Add(result);
                if (!isDuplicate)
                {
                    LastResultAt = receivedAt;
                    MarkBusinessActivity();
                }
                IsTighteningResultSubscribed = true;
                if (LastError?.Contains("subscription state is unconfirmed", StringComparison.Ordinal) == true)
                    LastError = null;
                break;
            case KeepAliveMessage:
                IsAwaitingKeepAliveResponse = false;
                break;
            case CommandAcceptedMessage { AcceptedMid: 18 or 38 }:
                ProgramSelectionState = ProgramSelectionState.Accepted;
                LastError = null;
                break;
            case CommandErrorMessage { FailedMid: 18 or 38 } error:
                ProgramSelectionState = ProgramSelectionState.Rejected;
                LastError = $"{Endpoint} | {SelectedProgramKind} | Program ID {SelectedProgramId} | " +
                            $"MID {error.FailedMid:0000} | Error {error.ErrorCode:00}: {error.Description}";
                break;
            case CommandAcceptedMessage { AcceptedMid: 60 }:
                IsTighteningResultSubscribed = true;
                if (LastError?.Contains("subscription state is unconfirmed", StringComparison.Ordinal) == true)
                    LastError = null;
                break;
            case CommandErrorMessage { FailedMid: 60 } error:
                IsTighteningResultSubscribed = false;
                LastError = $"{Endpoint} | MID 0060 | Error {error.ErrorCode:00}: {error.Description}";
                break;
        }

        return isDuplicate;
    }

    private static void ThrowIfCommandRejected(IOpenProtocolMessage response)
    {
        if (response is CommandErrorMessage error)
        {
            throw new OpenProtocolCommandException(error.FailedMid, error.ErrorCode, error.Description);
        }
    }

    private async Task CloseTransportAsync(bool waitForReceiveLoop)
    {
        var cancellation = _connectionCancellation;
        var stream = _networkStream;
        var client = _tcpClient;
        var receiveLoop = _receiveLoopTask;
        var maintenanceLoop = _maintenanceLoopTask;

        _connectionCancellation = null;
        _networkStream = null;
        _tcpClient = null;
        _receiveLoopTask = null;
        _maintenanceLoopTask = null;

        if (cancellation is not null)
        {
            await cancellation.CancelAsync().ConfigureAwait(false);
        }

        stream?.Dispose();
        client?.Dispose();

        if (waitForReceiveLoop && receiveLoop is not null)
        {
            try
            {
                await receiveLoop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        if (maintenanceLoop is not null)
        {
            try
            {
                await maintenanceLoop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        cancellation?.Dispose();
        IsTighteningResultSubscribed = false;
        _streamDecoder.Reset();
    }

    private void HandlePendingCommandChanged(object? sender, EventArgs e) =>
        OnPropertyChanged(nameof(PendingCommandMid));

    private void HandleSettingsChanged(object? sender, EventArgs e) =>
        OnPropertyChanged(nameof(BusinessTimeoutExpiresAt));

    private async Task MaintenanceLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var settings = _settingsService.Current;
                await Task.Delay(
                    settings.MaintenanceCheckInterval,
                    _timeProvider,
                    cancellationToken).ConfigureAwait(false);

                if (GetElapsed(_businessLastActivityTimestamp) >= settings.BusinessInactivityTimeout)
                {
                    await CloseFromMaintenanceAsync(
                        "Business inactivity timeout",
                        isFault: false).ConfigureAwait(false);
                    return;
                }

                if (IsAwaitingKeepAliveResponse)
                {
                    if (GetElapsed(_keepAliveSentTimestamp) >= settings.KeepAliveResponseTimeout)
                    {
                        await CloseFromMaintenanceAsync(
                            "Keepalive response timeout",
                            isFault: true).ConfigureAwait(false);
                        return;
                    }

                    continue;
                }

                if (GetElapsed(_protocolLastExchangeTimestamp) >= settings.KeepAliveInactivityInterval)
                {
                    await SendMessageAsync(new KeepAliveMessage(), cancellationToken).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            await CloseFromMaintenanceAsync(exception.Message, isFault: true).ConfigureAwait(false);
        }
    }

    private async Task CloseFromMaintenanceAsync(string reason, bool isFault)
    {
        _diagnosticLog.Error(Endpoint, $"Maintenance closing session | Fault={isFault} | Reason={reason}");
        LastError = reason;
        State = isFault ? ToolSessionState.Faulted : ToolSessionState.Closing;
        IsAwaitingKeepAliveResponse = false;
        _commandQueue.FailPending(new TimeoutException(reason));

        if (_connectionCancellation is not null)
        {
            await _connectionCancellation.CancelAsync().ConfigureAwait(false);
        }

        _networkStream?.Dispose();
        _tcpClient?.Dispose();

        if (!isFault)
        {
            _stopRequested = true;
            State = ToolSessionState.Disconnected;
        }
        else
        {
            ScheduleReconnect(new TimeoutException(reason));
        }
    }

    public static TimeSpan GetReconnectBaseDelay(int attempt, TimeSpan maximumDelay)
    {
        var seconds = attempt switch
        {
            <= 1 => 1,
            2 => 2,
            3 => 5,
            _ => 10
        };
        return TimeSpan.FromTicks(Math.Min(TimeSpan.FromSeconds(seconds).Ticks, maximumDelay.Ticks));
    }

    private void ScheduleReconnect(Exception reason)
    {
        var settings = _settingsService.Current;
        if (_stopRequested || _disposed || !settings.EnableAutomaticReconnect)
            return;

        lock (_reconnectSync)
        {
            if (_reconnectLoopTask is { IsCompleted: false })
                return;

            _reconnectCancellation?.Dispose();
            _reconnectCancellation = new CancellationTokenSource();
            _reconnectLoopTask = ReconnectLoopAsync(reason, _reconnectCancellation.Token);
        }
    }

    private async Task ReconnectLoopAsync(Exception initialReason, CancellationToken cancellationToken)
    {
        var reason = initialReason;
        try
        {
            while (!cancellationToken.IsCancellationRequested && !_stopRequested && !_disposed)
            {
                var settings = _settingsService.Current;
                var attempt = ReconnectAttemptCount + 1;
                if (settings.MaximumReconnectAttempts > 0 && attempt > settings.MaximumReconnectAttempts)
                {
                    LastError = $"Automatic reconnect stopped after {ReconnectAttemptCount} attempts. Last error: {reason.Message}";
                    State = ToolSessionState.Faulted;
                    return;
                }

                if (GetElapsed(_businessLastActivityTimestamp) >= settings.BusinessInactivityTimeout)
                {
                    _stopRequested = true;
                    LastError = "Business inactivity timeout";
                    State = ToolSessionState.Disconnected;
                    return;
                }

                ReconnectAttemptCount = attempt;
                var baseDelay = GetReconnectBaseDelay(attempt, settings.MaximumReconnectDelay);
                var jitter = TimeSpan.FromMilliseconds(Random.Shared.Next(0, 251));
                var delay = TimeSpan.FromTicks(Math.Min(
                    (baseDelay + jitter).Ticks,
                    settings.MaximumReconnectDelay.Ticks));
                NextReconnectAt = _timeProvider.GetUtcNow() + delay;
                State = ToolSessionState.Reconnecting;
                _diagnosticLog.Error(
                    Endpoint,
                    $"Reconnect scheduled | Attempt={attempt} | Delay={delay} | RetryAt={NextReconnectAt:O} | " +
                    $"ReasonType={reason.GetType().Name} | Reason={reason.Message}",
                    reason is SocketException or IOException ? reason : null);

                await Task.Delay(delay, _timeProvider, cancellationToken).ConfigureAwait(false);
                NextReconnectAt = null;
                if (_stopRequested || cancellationToken.IsCancellationRequested)
                    return;

                try
                {
                    State = ToolSessionState.Faulted;
                    await StartAsync(
                        subscribeToTighteningResults: true,
                        resetBusinessTimeout: false,
                        cancellationToken).ConfigureAwait(false);
                    if (State != ToolSessionState.Ready)
                        throw new OpenProtocolException($"Reconnect attempt ended in state {State}.");

                    _diagnosticLog.Info(Endpoint, $"Reconnect succeeded | Attempt={attempt}");
                    ReconnectAttemptCount = 0;
                    NextReconnectAt = null;
                    await RestoreProgramAfterReconnectAsync(cancellationToken).ConfigureAwait(false);
                    return;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception exception)
                {
                    reason = exception;
                    LastError = $"Reconnect attempt {attempt} failed: {exception.Message}";
                    _diagnosticLog.Error(Endpoint, $"Reconnect failed | Attempt={attempt}", exception);
                }
            }
        }
        finally
        {
            NextReconnectAt = null;
            lock (_reconnectSync)
            {
                if (_reconnectLoopTask?.Id == Task.CurrentId)
                    _reconnectLoopTask = null;
            }
        }
    }

    private async Task RestoreProgramAfterReconnectAsync(CancellationToken cancellationToken)
    {
        if (!_settingsService.Current.RestoreSelectedProgramAfterReconnect ||
            string.IsNullOrWhiteSpace(_lastAcceptedProgramId) ||
            _lastAcceptedProgramKind is null)
            return;

        try
        {
            var profile = _settingsService.Current.ControllerProfile with { ProgramKind = _lastAcceptedProgramKind.Value };
            var strategy = new ProgramSelectionStrategyFactory().Create(profile);
            await SelectProgramAsync(_lastAcceptedProgramId, strategy, cancellationToken).ConfigureAwait(false);
            _diagnosticLog.Info(
                Endpoint,
                $"Program restored after reconnect | Kind={_lastAcceptedProgramKind} | Program={_lastAcceptedProgramId}");
        }
        catch (Exception exception)
        {
            State = ToolSessionState.Ready;
            LastError = $"Reconnect succeeded, but program restore failed: {exception.Message}";
            _diagnosticLog.Error(Endpoint, "Program restore after reconnect failed; connection remains Ready", exception);
        }
    }

    private void MarkProtocolActivity()
    {
        _protocolLastExchangeTimestamp = _timeProvider.GetTimestamp();
        ProtocolLastExchange = _timeProvider.GetUtcNow();
    }

    private void MarkBusinessActivity()
    {
        _businessLastActivityTimestamp = _timeProvider.GetTimestamp();
        BusinessLastActivity = _timeProvider.GetUtcNow();
        OnPropertyChanged(nameof(BusinessTimeoutExpiresAt));
    }

    private TimeSpan GetElapsed(long startingTimestamp) =>
        _timeProvider.GetElapsedTime(startingTimestamp, _timeProvider.GetTimestamp());

    private static string EscapeReceivedBytes(ReadOnlySpan<byte> bytes)
    {
        var builder = new StringBuilder(bytes.Length + 16);
        foreach (var value in bytes)
        {
            builder.Append(value switch
            {
                0 => "<NUL>",
                >= 32 and <= 126 => ((char)value).ToString(),
                _ => $"\\x{value:X2}"
            });
        }
        return builder.ToString();
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);
}
