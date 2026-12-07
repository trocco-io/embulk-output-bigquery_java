package org.embulk.output.bigquery_java.converter.time;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.TimeFormatOption;
import org.embulk.util.timestamp.TimestampFormatter;

// The time parsers of a task, one per column option or nested field option, built on first use
// and kept for every value after it. Ruby builds its converter once per column
// (ValueConverterFactory's initialize); the converters here are static, so the page output makes
// this once and hands it down to them. Keyed by what a parser is made of (the timezone
// and the timestamp_format, which a DATE is read without), so that options alike share one and
// nothing depends on the
// task handing back the same option objects. One page output is used by one thread, so a plain
// map.
public final class RubyCompatibleTimeParserFactory {
  // When the run started, see RubyCompatibleTimeParser.zoneOffset().
  private final Instant startedAt;
  // default_timezone and default_timestamp_format, for an option with none of its own.
  private final String defaultTimezone;
  private final String defaultTimestampFormat;
  // By timezone, then by pattern: two lookups on the strings as they are, nothing built per
  // value. No pattern is the null key, which a HashMap takes.
  private final Map<String, Map<String, RubyCompatibleTimeParser>> parsers = new HashMap<>();
  // The formatter an embulk timestamp is written out with, by timezone and pattern, see writer().
  private final Map<String, Map<String, TimestampFormatter>> writers = new HashMap<>();

  public RubyCompatibleTimeParserFactory(
      Instant startedAt, String defaultTimezone, String defaultTimestampFormat) {
    this.startedAt = startedAt;
    this.defaultTimezone = defaultTimezone;
    this.defaultTimestampFormat = defaultTimestampFormat;
  }

  // The parser of an option, as `type`: its timestamp_format, if any, and its timezone or the
  // default. Not the timestamp_format of a DATE, which ruby's converter never looks at (a DATE is
  // read with Time.parse), so that one no value is read with is never built or checked. Whatever
  // building it throws is about the pattern or the timezone, i.e. the configuration, and nothing
  // is kept for it.
  public RubyCompatibleTimeParser parserFor(
      TimeFormatOption option, BigqueryColumnOptionType type) {
    String pattern =
        RubyCompatibleTimeParser.readsWithoutPattern(type)
            ? null
            : option.getTimestampFormat().orElse(null);
    String timezone = option.getTimezone().orElse(defaultTimezone);
    return parsers
        .computeIfAbsent(timezone, t -> new HashMap<>())
        .computeIfAbsent(pattern, p -> RubyCompatibleTimeParser.of(p, timezone, startedAt));
  }

  // The formatter an embulk timestamp is written out with for an option, as its type has it
  // (ruby's timestamp_converter: the option's timestamp_format or the default for a STRING,
  // "%Y-%m-%d %H:%M:%S.%6N" for a DATETIME, "%Y-%m-%d" for a DATE), in the offset the option's
  // timezone gives the run (localtime(zone_offset)), built once as the parser is.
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
