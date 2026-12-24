package org.embulk.output.bigquery_java.converter.time;

// A timezone or a timestamp_format the converters can't take: a configuration error, told apart
// from a value's error by its type, so that a caller lets it through where it wraps the other
// (the RECORD branches), and the transaction tells it as a ConfigException. An
// IllegalArgumentException for the callers that only know that much.
public final class TimeOptionException extends IllegalArgumentException {
  public TimeOptionException(String message) {
    super(message);
  }

  public TimeOptionException(String message, Throwable cause) {
    super(message, cause);
  }
}
