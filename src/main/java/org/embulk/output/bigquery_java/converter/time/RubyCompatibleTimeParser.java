package org.embulk.output.bigquery_java.converter.time;

import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.Year;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.time.zone.ZoneOffsetTransition;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Supplier;

// How ruby turns a string into a DATE value (ValueConverterFactory's string_converter):
// Time.parse(val).strftime("%Y-%m-%d"), neither `timestamp_format` nor `timezone` looked at.
// Time.parse is a port of the ruby plugin's own runtime (RubyDateParse, RubyTime), so that a
// value reads the same here as there.
//
// A string read as a TIMESTAMP or a DATETIME with a `timestamp_format` (ruby: Time.strptime) is
// not read here: the transaction refuses that configuration (BigqueryConfigValidator).
//
// A value Time.parse doesn't read is a DateTimeParseException.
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
  private static final DateTimeFormatter DATE_FORMAT = dateFormat().toFormatter();

  // Time.now, asked for each value as ruby asks, and the JVM's zone, ruby's "local time": see
  // RubyTime.
  private final Supplier<Instant> now;
  private final ZoneId local;
  // The dates the local zone skipped, see isWrittenAsRubyWritesIt().
  private final Set<LocalDate> datesWithoutMidnight;

  // What a value leaves unread is filled in from the clock as the value is read (ruby: Time.now),
  // in the JVM's zone.
  public RubyCompatibleTimeParser() {
    this(Instant::now, ZoneId.systemDefault());
  }

  // With a clock and a local zone of the caller's, for a test.
  RubyCompatibleTimeParser(Supplier<Instant> now, ZoneId local) {
    this.now = now;
    this.local = local;
    this.datesWithoutMidnight = datesWithoutMidnight(local);
  }

  // What ruby's string_converter makes of `src` as a DATE. A value Time.parse doesn't read
  // throws, as ruby raises there.
  public String convertDate(String src) {
    return isWrittenAsRubyWritesIt(src) ? src : DATE_FORMAT.format(parseDate(src));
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
  // with_typecast_error has it, with a message in any case.
  private static DateTimeParseException valueError(String src, RuntimeException e) {
    String message = e.getMessage() != null ? e.getMessage() : e.toString();
    return new DateTimeParseException(message, src, 0, e);
  }

  // time.strftime("%Y-%m-%d %H:%M:%S.%6N %:z"), a TIMESTAMP as it is written.
  public static String formatTimestamp(OffsetDateTime time) {
    return time.format(TIMESTAMP_FORMAT);
  }

  // TimeWithZone.zone_offset(timezone): for a named zone, ruby takes the offset of the zone's
  // current period, read once when the converter is made, i.e. at the start of the run: not
  // at the time of the value, and not again for each record, so that a run crossing a daylight
  // saving transition stamps every value with the one offset. `startedAt` is that moment, taken
  // once in the transaction, for every task. For a fixed offset none of this matters.
  public static ZoneOffset zoneOffset(String timezone, Instant startedAt) {
    return Timezones.zoneId(timezone).getRules().getOffset(startedAt);
  }
}
