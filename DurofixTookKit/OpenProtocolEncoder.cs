using System.Buffers.Text;

namespace DurofixToolKit.Protocol;

public sealed class OpenProtocolEncoder
{
    public const byte NullTerminator = 0x00;

    public byte[] Encode(OpenProtocolFrame frame)
    {
        ArgumentNullException.ThrowIfNull(frame);

        var length = checked(OpenProtocolHeader.Size + frame.Data.Length);
        var header = frame.Header.WithLength(length).Validate();
        var encoded = new byte[length + 1];
        encoded.AsSpan(0, OpenProtocolHeader.Size).Fill((byte)' ');

        EnsureAsciiData(frame.Data.Span);

        WriteDigits(encoded.AsSpan(0, 4), length, 4, "Length");
        WriteDigits(encoded.AsSpan(4, 4), header.Mid, 4, "MID");
        if (!header.RevisionIsBlank)
        {
            WriteDigits(encoded.AsSpan(8, 3), header.Revision, 3, "Revision");
        }
        encoded[11] = header.NoAck switch
        {
            true => (byte)'1',
            false => (byte)'0',
            null => (byte)' '
        };
        WriteOptionalDigits(encoded.AsSpan(12, 2), header.StationId, 2, "Station ID");
        WriteOptionalDigits(encoded.AsSpan(14, 2), header.SpindleId, 2, "Spindle ID");
        WriteOptionalDigits(encoded.AsSpan(16, 2), header.SequenceNumber, 2, "Sequence number");
        WriteOptionalDigit(encoded.AsSpan(18, 1), header.MessagePartCount);
        WriteOptionalDigit(encoded.AsSpan(19, 1), header.MessagePartNumber);

        frame.Data.Span.CopyTo(encoded.AsSpan(OpenProtocolHeader.Size));
        encoded[length] = NullTerminator;
        return encoded;
    }

    public OpenProtocolFrame Decode(ReadOnlySpan<byte> encoded)
    {
        if (encoded.Length < OpenProtocolHeader.Size + 1)
        {
            throw new OpenProtocolException("Encoded frame is shorter than the 20-byte header plus NUL.");
        }

        var header = OpenProtocolHeader.Parse(encoded[..OpenProtocolHeader.Size]);
        var expectedSize = checked(header.Length + 1);

        if (encoded.Length != expectedSize)
        {
            throw new OpenProtocolException(
                $"Frame contains {encoded.Length} bytes, but header Length requires {expectedSize} including NUL.");
        }

        if (encoded[header.Length] != NullTerminator)
        {
            throw new OpenProtocolException("ASCII Open Protocol frame is not NUL terminated at Length + 1.");
        }

        var dataSpan = encoded.Slice(OpenProtocolHeader.Size, header.Length - OpenProtocolHeader.Size);
        EnsureAsciiData(dataSpan);
        var data = dataSpan.ToArray();
        return new OpenProtocolFrame(header, data);
    }

    private static void EnsureAsciiData(ReadOnlySpan<byte> data)
    {
        foreach (var value in data)
        {
            if (value is 0 or > 0x7F)
            {
                throw new OpenProtocolException(
                    "Supported Open Protocol messages must contain non-NUL ASCII data.");
            }
        }
    }

    private static void WriteOptionalDigits(
        Span<byte> destination,
        int? value,
        int width,
        string fieldName)
    {
        if (!value.HasValue)
        {
            destination.Fill((byte)' ');
            return;
        }

        WriteDigits(destination, value.Value, width, fieldName);
    }

    private static void WriteOptionalDigit(Span<byte> destination, int? value)
    {
        destination[0] = value.HasValue ? (byte)('0' + value.Value) : (byte)' ';
    }

    private static void WriteDigits(Span<byte> destination, int value, int width, string fieldName)
    {
        Span<byte> temporary = stackalloc byte[16];
        if (!Utf8Formatter.TryFormat(value, temporary, out var written))
        {
            throw new OpenProtocolException($"Unable to format {fieldName}.");
        }

        if (written > width)
        {
            throw new OpenProtocolException($"{fieldName} does not fit in {width} ASCII digits.");
        }

        destination.Fill((byte)'0');
        temporary[..written].CopyTo(destination[(width - written)..]);
    }
}
