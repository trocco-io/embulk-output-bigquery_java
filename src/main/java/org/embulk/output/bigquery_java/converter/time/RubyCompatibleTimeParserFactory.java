package org.embulk.output.bigquery_java.converter.time;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.TimeFormatOption;
import org.embulk.util.timestamp.TimestampFormatter;

// What a task reads and writes times with, built once and kept for every value after it. Ruby
// builds its converter once per column (ValueConverterFactory's initialize); the converters here
// are static, so the page output makes this once and hands it down to them. One page output is
// used by one thread, so a plain map.
public final class RubyCompatibleTimeParserFactory {
  // When the run started, see RubyCompatibleTimeParser.zoneOffset().
  private final Instant startedAt;
  // default_timezone and default_timestamp_format, for an option with none of its own.
  private final String defaultTimezone;
  private final String defaultTimestampFormat;
  // The one reader of a DATE, which is read with no option at all.
  private final RubyCompatibleTimeParser dateParser = new RubyCompatibleTimeParser();
  // The formatter an embulk timestamp is written out with, by timezone and pattern, see writer().
  private final Map<String, Map<String, TimestampFormatter>> writers = new HashMap<>();

  public RubyCompatibleTimeParserFactory(
      Instant startedAt, String defaultTimezone, String defaultTimestampFormat) {
    this.startedAt = startedAt;
    this.defaultTimezone = defaultTimezone;
    this.defaultTimestampFormat = defaultTimestampFormat;
  }

  // The parser a string is read as a DATE with, whatever the column's options.
  public RubyCompatibleTimeParser dateParser() {
    return dateParser;
  }

  // The formatter an embulk timestamp is written out with for an option, as its type has it
  // (ruby's timestamp_converter: the option's timestamp_format or the default for a STRING,
  // "%Y-%m-%d %H:%M:%S.%6N" for a DATETIME, "%Y-%m-%d" for a DATE), in the offset the option's
  // timezone gives the run (localtime(zone_offset)), built on first use and kept.
  public TimestampFormatter writerFor(TimeFormatOption option, BigqueryColumnOptionType type) {
    String pattern = pattern(option, type);
    String timezone = option.getTimezone().orElse(defaultTimezone);
    return writers
        .computeIfAbsent(timezone, t -> new HashMap<>())
        .computeIfAbsent(pattern, p -> writer(p, timezone));
  }

  private String pattern(TimeFormatOption option, BigqueryColumnOptionType type) {
    switch (type) {
      case STRING:
        return option.getTimestampFormat().orElse(defaultTimestampFormat);
      case DATETIME:
        return "%Y-%m-%d %H:%M:%S.%6N";
      case DATE:
        return "%Y-%m-%d";
      default:
        throw new AssertionError("not written as a time: " + type);
    }
  }

  private TimestampFormatter writer(String pattern, String timezone) {
    return TimestampFormatter.builder(pattern, true)
        .setDefaultZoneOffset(RubyCompatibleTimeParser.zoneOffset(timezone, startedAt))
        .build();
  }
}
