package org.embulk.output.bigquery_java.converter.time;

import java.text.ParsePosition;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.Year;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.time.zone.ZoneOffsetTransition;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.util.rubytime.RubyDateTimeFormatter;
import org.embulk.util.timestamp.TimestampFormatter;

// How ruby turns a string into a TIMESTAMP, DATETIME or DATE value (ValueConverterFactory's
// string_converter): Time.strptime(val, timestamp_format) for a TIMESTAMP or a DATETIME,
// Time.parse(val) for a DATE, the wall clock kept as written and the zone only ever swapped for
// `timezone` (TimeWithZone.set_zone_offset), never applied. Time.parse and Time.strptime are
// ports of the ruby plugin's own runtime (RubyDateParse, RubyTime), so that a value reads the
// same here as there; a java: pattern, which ruby doesn't have, is read as embulk reads it.
//
// One instance per (timestamp_format, timezone), as ruby has one converter per column: the
// formatters and the zone are built once, in of(), and every value is read with them.
//
// Two kinds of failure, told apart for the converters: whatever of() throws is about the pattern
// or the timezone, i.e. the configuration (ruby: the converter's initialize); a value the pattern
// doesn't read is a DateTimeParseException, from strptime() and parseDate() alike.
public final class RubyCompatibleTimeParser {
  // The date as ruby's "%Y-%m-%d" writes it: a year of four digits or more with no sign for a
  // positive one (12020-05-01, where a uuuu pattern would write +12020-05-01).
  private static DateTimeFormatterBuilder dateFormat() {
    return new DateTimeFormatterBuilder()
        .appendValue(ChronoField.YEAR, 4, 9, SignStyle.NORMAL)
        .appendLiteral('-')
        .appendValue(ChronoField.MONTH_OF_YEAR, 2)
        .appendLiteral('-')
        .appendValue(ChronoField.DAY_OF_MONTH, 2);
  }

  private static final DateTimeFormatter TIMESTAMP_FORMAT =
      dateFormat().appendPattern(" HH:mm:ss.SSSSSS xxx").toFormatter();
  private static final DateTimeFormatter DATETIME_FORMAT =
      dateFormat().appendPattern(" HH:mm:ss.SSSSSS").toFormatter();
  private static final DateTimeFormatter DATE_FORMAT = dateFormat().toFormatter();

  // Time.strptime's reading of the timestamp_format (a plain or a ruby: pattern), or null for a
  // java: pattern or none.
  private final RubyDateTimeFormatter rubyFormatter;
  // Embulk's reading of a java: pattern, with a second look at the value for the zone it is
  // written in (which embulk's formatter resolves away); null otherwise.
  private final TimestampFormatter javaFormatter;
  private final Function<String, ZoneId> javaZoneWrittenIn;
  private final ZoneOffset javaDefaultOffset;
  // TimeWithZone.zone_offset(timezone), see zoneOffset().
  private final ZoneOffset zoneOffset;
  // Time.now, asked for each value as ruby asks, and the JVM's zone, ruby's "local time": see
  // RubyTime.
  private final Supplier<Instant> now;
  private final ZoneId local;
  // The dates the local zone skipped, see isWrittenAsRubyWritesIt().
  private final Set<LocalDate> datesWithoutMidnight;

  private RubyCompatibleTimeParser(
      RubyDateTimeFormatter rubyFormatter,
      TimestampFormatter javaFormatter,
      Function<String, ZoneId> javaZoneWrittenIn,
      ZoneOffset javaDefaultOffset,
      ZoneOffset zoneOffset,
      Supplier<Instant> now,
      ZoneId local) {
    this.rubyFormatter = rubyFormatter;
    this.javaFormatter = javaFormatter;
    this.javaZoneWrittenIn = javaZoneWrittenIn;
    this.javaDefaultOffset = javaDefaultOffset;
    this.zoneOffset = zoneOffset;
    this.now = now;
    this.local = local;
    this.datesWithoutMidnight = datesWithoutMidnight(local);
  }

  // The configuration, as ruby's converter checks it in its initialize: a timezone embulk knows
  // (ruby: zone_offset, whatever the type), and a pattern that builds, if there is one. Thrown
  // as what it is. `startedAt` is when the run started, see zoneOffset(). What a value leaves
  // unread is filled in from the clock as the value is read (ruby: Time.now), in the JVM's zone.
  public static RubyCompatibleTimeParser of(String pattern, String timezone, Instant startedAt) {
    return of(pattern, timezone, startedAt, Instant::now, ZoneId.systemDefault());
  }

  // With the clock stopped at the run's start and a local zone of the caller's, for a test.
  public static RubyCompatibleTimeParser of(
      String pattern, String timezone, Instant startedAt, ZoneId local) {
    return of(pattern, timezone, startedAt, () -> startedAt, local);
  }

  static RubyCompatibleTimeParser of(
      String pattern, String timezone, Instant startedAt, Supplier<Instant> now, ZoneId local) {
    ZoneOffset zoneOffset = zoneOffset(timezone, startedAt);
    if (pattern == null) {
      return new RubyCompatibleTimeParser(null, null, null, null, zoneOffset, now, local);
    }
    checkPattern(pattern, true);
    if (!pattern.startsWith("java:")) {
      // A ruby: prefix is ruby's own kind of pattern, read as ruby reads it, like a plain one.
      return new RubyCompatibleTimeParser(
          RubyDateTimeFormatter.ofPattern(bare(pattern)), null, null, null, zoneOffset, now, local);
    }
    // Embulk's java: formatter takes a fixed offset as its default: the local zone's at the
    // run's start, as ruby reads local time.
    ZoneOffset localOffset = local.getRules().getOffset(startedAt);
    TimestampFormatter formatter =
        formatter(pattern, builder -> builder.setDefaultZoneOffset(localOffset));
    return new RubyCompatibleTimeParser(
        null,
        formatter,
        hasZoneDirective(pattern) ? javaZoneWrittenIn(pattern) : null,
        localOffset,
        zoneOffset,
        now,
        local);
  }

  // What the formatters refuse in a pattern, told as the configuration error it is
  // (TimeOptionException): a java: letter DateTimeFormatter doesn't know, and a java: zone letter
  // that isn't an offset (V, z), which embulk's formatter refuses on the first value read with
  // it, and can't write either from the fixed offset a value is written in. A ruby pattern that
  // reads no field of a time at all (%Z alone) is refused the same way where a value is read with
  // it: ruby's Time.strptime would refuse every value ("no time information"). Not a java: one:
  // embulk's formatter fills in 1970-01-01 00:00 and reads every value. The transaction checks
  // every option with this, so that a run never gets to of() with one.
  public static void checkPattern(String pattern, boolean parses) {
    if (pattern.startsWith("java:")) {
      formatter(pattern, builder -> builder);
      return;
    }
    if (parses && !readsAField(pattern)) {
      throw new TimeOptionException(
          String.format(
              "timestamp_format is invalid: %s: no field of a time is read with it", pattern));
    }
  }

  // Embulk's formatter of a java: pattern, built with `defaults` set on its builder, or what
  // checkPattern() tells of it.
  private static TimestampFormatter formatter(
      String pattern, UnaryOperator<TimestampFormatter.Builder> defaults) {
    try {
      if (outsideQuotes(bare(pattern)).matches(".*[Vz].*")) {
        throw new IllegalArgumentException(
            "Non-offset zone IDs are unaccepted in 'java:' formats: " + bare(pattern));
      }
      return defaults.apply(TimestampFormatter.builder(pattern, true)).build();
    } catch (RuntimeException e) {
      throw new TimeOptionException(
          String.format("timestamp_format is invalid: %s: %s", pattern, e.getMessage()), e);
    }
  }

  // The pattern without its java: or ruby: prefix.
  private static String bare(String pattern) {
    return pattern.startsWith("java:") || pattern.startsWith("ruby:")
        ? pattern.substring(5)
        : pattern;
  }

  // A ruby directive's letter, its flags, width and E/O modifier passed over; %% is a literal, no
  // letter.
  private static final Pattern DIRECTIVE =
      Pattern.compile("%(?:%|[-_0^#]*\\d*:{0,3}[EO]?([A-Za-z+]))");

  // Whether a ruby pattern reads a field Time.strptime makes a time of: a year (%Y %y, %s %Q
  // the whole time), a month (%m %b %B %h), a day (%d %e), an hour (%H %I %k %l), a minute (%M),
  // a second (%S) or a fraction (%L %N), or a composite of them (%c %x %D %F %v %+ %X %T %R %r).
  // Not %j, %C alone, %G, %g, %U, %W, %V, %u, %w, %a, %A, %p, %Z, %z: make_time takes nothing
  // from them.
  private static boolean readsAField(String pattern) {
    Matcher m = DIRECTIVE.matcher(bare(pattern));
    while (m.find()) {
      if (m.group(1) != null && "YymbBhdeHIklMSLNsQcxDFv+XTRr".indexOf(m.group(1)) >= 0) {
        return true;
      }
    }
    return false;
  }

  // Whether a value of `type` is read with the timestamp_format (Time.strptime): a TIMESTAMP or a
  // DATETIME. The one place the rule lives, for the factory and the validator too.
  public static boolean readsWithPattern(BigqueryColumnOptionType type) {
    return type == BigqueryColumnOptionType.TIMESTAMP || type == BigqueryColumnOptionType.DATETIME;
  }

  // Whether an embulk timestamp written as `type` is written with the timestamp_format (or
  // default_timestamp_format): a STRING; a DATETIME and a DATE have fixed patterns, a TIMESTAMP
  // its own.
  public static boolean writesWithPattern(BigqueryColumnOptionType type) {
    return type == BigqueryColumnOptionType.STRING;
  }

  // Whether a value of `type` is read without it (Time.parse): a DATE, whose timestamp_format
  // ruby's converter never looks at.
  public static boolean readsWithoutPattern(BigqueryColumnOptionType type) {
    return type == BigqueryColumnOptionType.DATE;
  }

  // Whether a value of `type` is read at all: a DATE always, a TIMESTAMP or DATETIME only with a
  // timestamp_format to read it with.
  public boolean reads(BigqueryColumnOptionType type) {
    return readsWithoutPattern(type) || rubyFormatter != null || javaFormatter != null;
  }

  // What ruby's string_converter makes of `src` as `type`. Null when the value is to be left as
  // it is: a TIMESTAMP or DATETIME with no timestamp_format to read it with ("Users must care of
  // BQ format by themselves"). A value the pattern doesn't read throws, as ruby raises there.
  public String convert(String src, BigqueryColumnOptionType type) {
    switch (type) {
      case TIMESTAMP:
        if (rubyFormatter == null && javaFormatter == null) {
          return null;
        }
        return formatTimestamp(strptime(src), zoneOffset);
      case DATETIME:
        if (rubyFormatter == null && javaFormatter == null) {
          return null;
        }
        return formatDatetime(strptime(src));
      case DATE:
        // As ruby, which reads a DATE with Time.parse whether or not timestamp_format is set.
        return isWrittenAsRubyWritesIt(src) ? src : DATE_FORMAT.format(parseDate(src));
      default:
        // Not an Exception, so a caller that keeps the value on one can't swallow a wrong call.
        throw new AssertionError("not a time type: " + type);
    }
  }

  // Time.strptime(val, pattern): the fields as written, in the offset the value is written in or
  // in local time, as RubyTime has it; the wall clock of that, which TimeWithZone.set_zone_offset
  // then keeps. A java: pattern is read by embulk's formatter, the wall clock read back in the
  // zone the value was written in, or the local offset the formatter took for one without.
  public LocalDateTime strptime(String src) {
    // Whatever is thrown here is about `src`: the configuration was checked by of().
    try {
      if (rubyFormatter != null) {
        return RubyTime.strptime(src, rubyFormatter, now.get(), local).toLocalDateTime();
      }
      Instant instant = javaFormatter.parse(src);
      ZoneId zone = javaZoneWrittenIn == null ? null : javaZoneWrittenIn.apply(src);
      return instant.atZone(zone != null ? zone : javaDefaultOffset).toLocalDateTime();
    } catch (DateTimeParseException e) {
      throw e;
    } catch (RuntimeException e) {
      throw valueError(src, e);
    }
  }

  // Time.parse(val).strftime("%Y-%m-%d"): the date of the time ruby makes of the text, in the
  // offset it leaves it in (the wall clock, which set_zone_offset keeps).
  public LocalDate parseDate(String src) {
    try {
      return RubyTime.parse(src, now.get(), local).toLocalDate();
    } catch (DateTimeParseException e) {
      throw e;
    } catch (RuntimeException e) {
      throw valueError(src, e);
    }
  }

  // Whether `src` is a date that parseDate() would only give back as it is written, so that the
  // reading can be skipped, which most values of a DATE are: four digits, two and two with a
  // hyphen between, nothing around them, of a day there is (0001-01-01 to 9999-12-31). Anything
  // else is left to parseDate(), 2020-02-30 too, which ruby makes 2020-03-01.
  //
  // Not a day the local zone skipped (Pacific/Apia had no 2011-12-30): ruby reads the date at
  // midnight in local time, which is the next day there.
  private boolean isWrittenAsRubyWritesIt(String src) {
    if (src.length() != 10 || src.charAt(4) != '-' || src.charAt(7) != '-') {
      return false;
    }
    int year = digits(src, 0, 4);
    int month = digits(src, 5, 7);
    int day = digits(src, 8, 10);
    if (year < 1 || month < 1 || month > 12 || day < 1 || day > lengthOfMonth(year, month)) {
      return false;
    }
    return datesWithoutMidnight.isEmpty()
        || !datesWithoutMidnight.contains(LocalDate.of(year, month, day));
  }

  // The number these characters write in the digits 0 to 9, or -1 when one of them is another.
  private static int digits(String src, int from, int to) {
    int number = 0;
    for (int at = from; at < to; at++) {
      char c = src.charAt(at);
      if (c < '0' || c > '9') {
        return -1;
      }
      number = number * 10 + (c - '0');
    }
    return number;
  }

  private static int lengthOfMonth(int year, int month) {
    if (month == 2) {
      return Year.isLeap(year) ? 29 : 28;
    }
    return month == 4 || month == 6 || month == 9 || month == 11 ? 30 : 31;
  }

  // The dates whose midnight the zone has skipped, a whole day gone from its calendar: where it
  // moved across the date line, mostly. There are a few, in a few zones, and none to come by a
  // rule: daylight saving time skips an hour.
  private static Set<LocalDate> datesWithoutMidnight(ZoneId zone) {
    Set<LocalDate> dates = new HashSet<>();
    for (ZoneOffsetTransition transition : zone.getRules().getTransitions()) {
      if (!transition.isGap()) {
        continue;
      }
      LocalDate last = transition.getDateTimeAfter().toLocalDate();
      for (LocalDate date = transition.getDateTimeBefore().toLocalDate();
          !date.isAfter(last);
          date = date.plusDays(1)) {
        if (!date.atStartOfDay(zone).toLocalDate().equals(date)) {
          dates.add(date);
        }
      }
    }
    return dates;
  }

  // Whatever else is thrown of a value is a value error like any other, as ruby's
  // with_typecast_error has it, with a message in any case. The configuration was checked by
  // of(), so none of it is a TimeOptionException.
  private static DateTimeParseException valueError(String src, RuntimeException e) {
    String message = e.getMessage() != null ? e.getMessage() : e.toString();
    return new DateTimeParseException(message, src, 0, e);
  }

  // TimeWithZone.set_zone_offset(time, zone_offset).strftime("%Y-%m-%d %H:%M:%S.%6N %:z")
  public static String formatTimestamp(LocalDateTime wallClock, ZoneOffset zoneOffset) {
    return formatTimestamp(wallClock.atOffset(zoneOffset));
  }

  // time.strftime("%Y-%m-%d %H:%M:%S.%6N %:z"), a TIMESTAMP as it is written.
  public static String formatTimestamp(OffsetDateTime time) {
    return time.format(TIMESTAMP_FORMAT);
  }

  // time.strftime("%Y-%m-%d %H:%M:%S.%6N")
  public static String formatDatetime(LocalDateTime wallClock) {
    return wallClock.format(DATETIME_FORMAT);
  }

  // TimeWithZone.zone_offset(timezone): for a named zone, ruby takes the offset of the zone's
  // current period, read once when the converter is made, i.e. at the start of the run: not
  // at the time of the value, and not again for each record, so that a run crossing a daylight
  // saving transition stamps every value with the one offset. `startedAt` is that moment, taken
  // once in the transaction, for every task. For a fixed offset none of this matters.
  public static ZoneOffset zoneOffset(String timezone, Instant startedAt) {
    return Timezones.zoneId(timezone).getRules().getOffset(startedAt);
  }

  // The zone a value is written in, as a java: pattern reads it: the same pattern parsed again,
  // unresolved and case-insensitive as embulk's JavaTimestampFormatter has it, for its zone or
  // offset, which embulk's resolution to an instant loses.
  private static Function<String, ZoneId> javaZoneWrittenIn(String pattern) {
    DateTimeFormatter formatter =
        new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .appendPattern(bare(pattern))
            .toFormatter(Locale.ENGLISH);
    return src -> {
      ParsePosition position = new ParsePosition(0);
      TemporalAccessor written = formatter.parseUnresolved(src, position);
      if (written == null || position.getErrorIndex() >= 0) {
        int index = Math.max(position.getErrorIndex(), 0);
        throw new DateTimeParseException(
            String.format("Text '%s' could not be parsed at index %d", src, index), src, index);
      }
      return written.query(TemporalQueries.zone());
    };
  }

  // A java: pattern without its quoted text, where a letter is a letter.
  private static String outsideQuotes(String javaPattern) {
    return javaPattern.replaceAll("'[^']*'", "");
  }

  // Whether a java: pattern reads a zone or an offset at all: V, z, O, X, x or Z outside its
  // quotes (a quoted letter is not one). A ruby pattern's zone is the port's business.
  static boolean hasZoneDirective(String javaPattern) {
    return outsideQuotes(bare(javaPattern)).matches(".*[VzOXxZ].*");
  }
}
