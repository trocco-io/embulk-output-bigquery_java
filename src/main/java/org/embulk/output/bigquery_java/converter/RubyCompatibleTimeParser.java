package org.embulk.output.bigquery_java.converter;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.util.rubytime.RubyDateTimeFormatter;
import org.embulk.util.rubytime.RubyTemporalQueries;
import org.embulk.util.timestamp.LegacyDateTimeZones;
import org.embulk.util.timestamp.TimestampFormatter;

// How ruby turns a string into a TIMESTAMP, DATETIME or DATE value (ValueConverterFactory's
// string_converter): the wall clock of the input is kept as written, and the zone is only ever
// swapped, never applied. See each method for the ruby expression it stands for.
final class RubyCompatibleTimeParser {
  private static final DateTimeFormatter TIMESTAMP_FORMAT =
      DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS xxx");
  private static final DateTimeFormatter DATETIME_FORMAT =
      DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS");

  // The shapes of ruby's Time.parse that are supported for DATE (see parseDate()).
  private static final Pattern YEAR_FIRST =
      Pattern.compile("(\\d{4})[-/](\\d{1,2})[-/](\\d{1,2})(?:[T\\s].*)?");
  private static final Pattern COMPACT = Pattern.compile("(\\d{4})(\\d{2})(\\d{2})(?:T.*)?");
  private static final Pattern DAY_FIRST =
      Pattern.compile("(\\d{1,2})[-/](\\d{1,2})[-/](\\d{4})(?:[T\\s].*)?");

  private RubyCompatibleTimeParser() {}

  // What ruby's string_converter makes of `src` as `type`. Null when the value is to be left as
  // it is: a TIMESTAMP or DATETIME with no timestamp_format to read it with ("Users must care of
  // BQ format by themselves"). A value the pattern doesn't read throws, as ruby raises there.
  static String convert(
      String src, BigqueryColumnOptionType type, String pattern, String timezone) {
    switch (type) {
      case TIMESTAMP:
        if (pattern == null) {
          return null;
        }
        return formatTimestamp(strptime(src, pattern, timezone), zoneOffsetNow(timezone));
      case DATETIME:
        if (pattern == null) {
          return null;
        }
        return formatDatetime(strptime(src, pattern, timezone));
      case DATE:
        // As ruby, which reads a DATE with Time.parse whether or not timestamp_format is set.
        return parseDate(src, pattern, timezone).toString();
      default:
        // Not an Exception, so a caller that keeps the value on one can't swallow a wrong call.
        throw new AssertionError("not a time type: " + type);
    }
  }

  // Time.strptime(val, pattern): the fields as written. An offset in the input (%z, %Z) is what
  // it was parsed with, so the wall clock comes back as written; without one the wall clock is
  // what `timezone` gives (ruby reads local time there, and drops the zone right after, so the
  // choice only shows for a pattern with no wall clock of its own, such as %s).
  //
  // A value the pattern doesn't read is a DateTimeParseException; anything else thrown here is
  // about the pattern or the timezone, i.e. the configuration, not the value.
  static LocalDateTime strptime(String src, String pattern, String timezone) {
    ZoneId defaultZone = zoneId(timezone);
    Instant instant =
        TimestampFormatter.builder(pattern, true)
            .setDefaultZoneFromString(timezone)
            .build()
            .parse(src);
    ZoneId parsedZone = zoneWrittenIn(src, pattern);
    return instant.atZone(parsedZone != null ? parsedZone : defaultZone).toLocalDateTime();
  }

  // Time.parse(val).strftime("%Y-%m-%d"): the date as written, whatever the offset after it.
  // ruby reads many more shapes than these (month names, two-digit years, ...); the ones here
  // are what the inputs seen in practice take, and a `timestamp_format` fills in for the rest.
  static LocalDate parseDate(String src, String timestampFormat, String timezone) {
    String s = src.trim();
    Matcher m = YEAR_FIRST.matcher(s);
    if (m.matches()) {
      return date(src, m.group(1), m.group(2), m.group(3));
    }
    m = COMPACT.matcher(s);
    if (m.matches()) {
      return date(src, m.group(1), m.group(2), m.group(3));
    }
    m = DAY_FIRST.matcher(s);
    if (m.matches()) {
      // ruby reads 01/05/2020 as the 1st of May, not January the 5th.
      return date(src, m.group(3), m.group(2), m.group(1));
    }
    if (timestampFormat != null) {
      return strptime(src, timestampFormat, timezone).toLocalDate();
    }
    throw new DateTimeParseException(String.format("no time information in \"%s\"", src), src, 0);
  }

  // A date that doesn't exist (12/25/2020 read day first) is a value error like any other, so
  // it is the DateTimeParseException a caller catches, not LocalDate's DateTimeException.
  private static LocalDate date(String src, String year, String month, String day) {
    try {
      return LocalDate.of(Integer.parseInt(year), Integer.parseInt(month), Integer.parseInt(day));
    } catch (DateTimeException e) {
      throw new DateTimeParseException(e.getMessage(), src, 0, e);
    }
  }

  // TimeWithZone.set_zone_offset(time, zone_offset).strftime("%Y-%m-%d %H:%M:%S.%6N %:z")
  static String formatTimestamp(LocalDateTime wallClock, ZoneOffset zoneOffset) {
    return wallClock.atOffset(zoneOffset).format(TIMESTAMP_FORMAT);
  }

  // time.strftime("%Y-%m-%d %H:%M:%S.%6N")
  static String formatDatetime(LocalDateTime wallClock) {
    return wallClock.format(DATETIME_FORMAT);
  }

  // TimeWithZone.zone_offset(timezone): for a named zone, ruby takes the offset of the zone's
  // current period, i.e. at the time of the run, not at the time being converted. For a fixed
  // offset the two are the same.
  static ZoneOffset zoneOffsetNow(String timezone) {
    return zoneId(timezone).getRules().getOffset(Instant.now());
  }

  // Null from embulk for a name it doesn't know, which would end in a NullPointerException with
  // nothing said; ruby's TimeWithZone.zone_offset raises "timezone format is invalid".
  private static ZoneId zoneId(String timezone) {
    ZoneId zoneId = LegacyDateTimeZones.toZoneId(timezone);
    if (zoneId == null) {
      throw new IllegalArgumentException(String.format("timezone format is invalid: %s", timezone));
    }
    return zoneId;
  }

  // The zone the input carries, or null when the pattern reads none.
  private static ZoneId zoneWrittenIn(String src, String pattern) {
    if (pattern.startsWith("java:")) {
      TemporalAccessor parsed = DateTimeFormatter.ofPattern(pattern.substring(5)).parse(src);
      return parsed.query(TemporalQueries.zone());
    }
    String rubyPattern = pattern.startsWith("ruby:") ? pattern.substring(5) : pattern;
    TemporalAccessor parsed = RubyDateTimeFormatter.ofPattern(rubyPattern).parseUnresolved(src);
    String zone = parsed.query(RubyTemporalQueries.zone());
    // The same table the parse above resolved this text with (embulk's legacy one, where PDT is
    // -08:00, not ruby's), so that the wall clock comes back exactly as written. Null only for a
    // name that table doesn't know, which the parse has already rejected.
    return zone == null ? null : LegacyDateTimeZones.toZoneId(zone);
  }
}
