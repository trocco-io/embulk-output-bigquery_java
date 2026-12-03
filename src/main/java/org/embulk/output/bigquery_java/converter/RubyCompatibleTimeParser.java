package org.embulk.output.bigquery_java.converter;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalQueries;
import java.util.Locale;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.util.rubytime.RubyDateTimeFormatter;
import org.embulk.util.rubytime.RubyTemporalQueries;
import org.embulk.util.rubytime.RubyTimeZones;
import org.embulk.util.timestamp.LegacyDateTimeZones;
import org.embulk.util.timestamp.TimestampFormatter;

// How ruby turns a string into a TIMESTAMP, DATETIME or DATE value (ValueConverterFactory's
// string_converter): the wall clock of the input is kept as written, and the zone is only ever
// swapped, never applied. See each method for the ruby expression it stands for.
//
// Two kinds of failure, told apart for the converters: a value the pattern doesn't read is a
// DateTimeParseException, from strptime() and parseDate() alike; anything else thrown is about
// the pattern or the timezone, i.e. the configuration, and is not one.
final class RubyCompatibleTimeParser {
  private static final DateTimeFormatter TIMESTAMP_FORMAT =
      DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS xxx");
  private static final DateTimeFormatter DATETIME_FORMAT =
      DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS");

  // The shapes of ruby's Time.parse that are supported for DATE (see parseDate()): the date,
  // with the same separator twice, and whatever follows it ignored.
  private static final Pattern YEAR_FIRST =
      Pattern.compile("(\\d{4})([-/])(\\d{1,2})\\2(\\d{1,2})(?:[T\\s].*)?");
  private static final Pattern COMPACT = Pattern.compile("(\\d{4})(\\d{2})(\\d{2})(?:[T\\s].*)?");
  private static final Pattern DAY_FIRST =
      Pattern.compile("(\\d{1,2})([-/])(\\d{1,2})\\2(\\d{4})(?:[T\\s].*)?");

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
  // it was parsed with, so the wall clock comes back as written; without one the input is read
  // at UTC and the wall clock read back there, so it is as written too, whatever `timezone` is
  // (ruby reads local time there and drops the zone right after; the choice only shows for a
  // pattern with no wall clock of its own, such as %s).
  static LocalDateTime strptime(String src, String pattern, String timezone) {
    // The configuration: a timezone embulk knows (ruby: zone_offset in the converter's
    // initialize, whatever the type), and a pattern that builds. Thrown as what it is.
    zoneId(timezone);
    TimestampFormatter formatter =
        TimestampFormatter.builder(pattern, true).setDefaultZoneOffset(ZoneOffset.UTC).build();
    Function<String, ZoneId> zoneWrittenIn = zoneReader(pattern);

    // The value: whatever is thrown from here on is about `src`.
    try {
      Instant instant = formatter.parse(src);
      ZoneId zone = zoneWrittenIn.apply(src);
      return instant.atZone(zone != null ? zone : ZoneOffset.UTC).toLocalDateTime();
    } catch (DateTimeParseException e) {
      throw e;
    } catch (DateTimeException e) {
      // A ruby: pattern's resolver tells an impossible date or zone as a plain DateTimeException.
      throw new DateTimeParseException(e.getMessage(), src, 0, e);
    }
  }

  // Time.parse(val).strftime("%Y-%m-%d"): the date as written, whatever the offset after it.
  // ruby reads many more shapes than these (month names, two-digit years, ...); the ones here
  // are what the inputs seen in practice take, and a `timestamp_format` fills in for the rest.
  static LocalDate parseDate(String src, String timestampFormat, String timezone) {
    String s = src.trim();
    Matcher m = YEAR_FIRST.matcher(s);
    if (m.matches()) {
      return date(src, m.group(1), m.group(3), m.group(4));
    }
    m = COMPACT.matcher(s);
    if (m.matches()) {
      return date(src, m.group(1), m.group(2), m.group(3));
    }
    m = DAY_FIRST.matcher(s);
    if (m.matches()) {
      // ruby reads 01/05/2020 as the 1st of May, not January the 5th.
      return date(src, m.group(4), m.group(3), m.group(1));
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

  // Reads the zone the input carries, or null when the pattern reads none. A second look at the
  // text with the same formatter and the same zone table embulk's parser used for this kind of
  // pattern, so that the wall clock comes back exactly as written:
  // - java: its DateTimeFormatter, case-insensitive as JavaTimestampFormatter builds it;
  // - ruby: ruby's own zone table (RubyTimeZones, as RubyTimestampFormatter's resolver), where a
  //   name it doesn't know is the parse's default, UTC;
  // - no prefix: embulk's legacy table (PDT is -08:00 there, not ruby's -07:00), where a name it
  //   doesn't know was rejected by the parse already.
  private static Function<String, ZoneId> zoneReader(String pattern) {
    if (pattern.startsWith("java:")) {
      DateTimeFormatter formatter =
          new DateTimeFormatterBuilder()
              .parseCaseInsensitive()
              .appendPattern(pattern.substring(5))
              .toFormatter(Locale.ENGLISH);
      return src -> formatter.parse(src).query(TemporalQueries.zone());
    }
    boolean rubyPrefixed = pattern.startsWith("ruby:");
    RubyDateTimeFormatter formatter =
        RubyDateTimeFormatter.ofPattern(rubyPrefixed ? pattern.substring(5) : pattern);
    return src -> {
      String zone = formatter.parseUnresolved(src).query(RubyTemporalQueries.zone());
      if (zone == null) {
        return null;
      }
      return rubyPrefixed
          ? RubyTimeZones.toZoneOffset(zone, ZoneOffset.UTC)
          : LegacyDateTimeZones.toZoneId(zone);
    };
  }
}
