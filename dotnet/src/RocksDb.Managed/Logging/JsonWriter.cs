using System.Globalization;
using System.Text;

namespace RocksDb.Managed.Logging;

/// <summary>
/// Port of JSONWriter (logging/event_logger.h): builds the JSON of EVENT_LOG_v1 lines and of VersionEdit::DebugJSON.
/// Keys and string values are escaped (<see cref="AppendEscaped"/>), non-finite doubles are written as <c>null</c>
/// (since RocksDB 11.14), so the output is always valid JSON. Booleans are written as <c>1</c> / <c>0</c>, like the
/// std::ostream default upstream.
/// </summary>
internal sealed class JsonWriter
{
    private enum State
    {
        ExpectKey,
        ExpectValue,
        InArray,
    }

    private readonly StringBuilder _sb = new();
    private State _state = State.ExpectKey;
    private bool _firstElement = true;
    private bool _inArray;

    public JsonWriter() => _sb.Append('{');

    /// <summary>
    /// JSONWriter::WriteString: appends <paramref name="s"/> between quotes, escaping '"', '\\' and control characters
    /// (\b, \f, \n, \r, \t, else \u00XX); everything else is copied as is.
    /// </summary>
    public static StringBuilder AppendEscaped(StringBuilder sb, string s)
    {
        sb.Append('"');
        foreach (char c in s)
        {
            switch (c)
            {
                case '"': sb.Append("\\\""); break;
                case '\\': sb.Append("\\\\"); break;
                case '\b': sb.Append("\\b"); break;
                case '\f': sb.Append("\\f"); break;
                case '\n': sb.Append("\\n"); break;
                case '\r': sb.Append("\\r"); break;
                case '\t': sb.Append("\\t"); break;
                default:
                    if (c < 0x20) sb.Append("\\u00").Append(((int)c).ToString("x2", CultureInfo.InvariantCulture));
                    else sb.Append(c);
                    break;
            }
        }
        return sb.Append('"');
    }

    /// <summary>
    /// A double as JSONWriter writes it: the std::ostream default (printf "%g": six significant digits, trailing zeros
    /// dropped, "e-07" style exponents), or <c>null</c> when not finite.
    /// </summary>
    public static string FormatDouble(double value)
    {
        if (!double.IsFinite(value)) return "null";
        // .NET's "G6" already writes at least two exponent digits ("E-07"); %g uses a lowercase 'e'.
        return value.ToString("G6", CultureInfo.InvariantCulture).Replace('E', 'e');
    }

    /// <summary>A key, or a string value (JSONWriter::operator&lt;&lt;(const char*)).</summary>
    public JsonWriter Add(string s)
    {
        if (_state == State.ExpectKey) AddKey(s);
        else AddRaw(null, s);
        return this;
    }

    public JsonWriter Add(long v) => AddRaw(v.ToString(CultureInfo.InvariantCulture), null);

    public JsonWriter Add(ulong v) => AddRaw(v.ToString(CultureInfo.InvariantCulture), null);

    public JsonWriter Add(bool v) => AddRaw(v ? "1" : "0", null);

    public JsonWriter Add(double v) => AddRaw(FormatDouble(v), null);

    private void AddKey(string key)
    {
        System.Diagnostics.Debug.Assert(_state == State.ExpectKey);
        if (!_firstElement) _sb.Append(", ");
        AppendEscaped(_sb, key);
        _sb.Append(": ");
        _state = State.ExpectValue;
        _firstElement = false;
    }

    /// <summary>AddValue: <paramref name="raw"/> written verbatim, else <paramref name="str"/> as an escaped string.</summary>
    private JsonWriter AddRaw(string? raw, string? str)
    {
        System.Diagnostics.Debug.Assert(_state is State.ExpectValue or State.InArray);
        if (_state == State.InArray && !_firstElement) _sb.Append(", ");
        if (raw is not null) _sb.Append(raw);
        else AppendEscaped(_sb, str!);
        if (_state != State.InArray) _state = State.ExpectKey;
        _firstElement = false;
        return this;
    }

    public void StartArray()
    {
        System.Diagnostics.Debug.Assert(_state == State.ExpectValue);
        _state = State.InArray;
        _inArray = true;
        _sb.Append('[');
        _firstElement = true;
    }

    public void EndArray()
    {
        System.Diagnostics.Debug.Assert(_state == State.InArray);
        _state = State.ExpectKey;
        _inArray = false;
        _sb.Append(']');
        _firstElement = false;
    }

    public void StartObject()
    {
        System.Diagnostics.Debug.Assert(_state == State.ExpectValue);
        _state = State.ExpectKey;
        _sb.Append('{');
        _firstElement = true;
    }

    public void EndObject()
    {
        System.Diagnostics.Debug.Assert(_state == State.ExpectKey);
        _sb.Append('}');
        _firstElement = false;
    }

    public void StartArrayedObject()
    {
        System.Diagnostics.Debug.Assert(_state == State.InArray && _inArray);
        _state = State.ExpectValue;
        if (!_firstElement) _sb.Append(", ");
        StartObject();
    }

    public void EndArrayedObject()
    {
        System.Diagnostics.Debug.Assert(_inArray);
        EndObject();
        _state = State.InArray;
    }

    /// <summary>JSONWriter::Get.</summary>
    public override string ToString() => _sb.ToString();
}
