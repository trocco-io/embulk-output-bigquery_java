package org.embulk.output.bigquery_java.converter.time;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.Locale;
import java.util.TimeZone;
import java.util.regex.Pattern;
import org.embulk.util.rubytime.RubyChronoFields;
import org.embulk.util.rubytime.RubyDateTimeFormatter;
import org.embulk.util.rubytime.RubyTemporalQueries;

// Ruby's Time.parse and Time.strptime, as the ruby plugin's runtime has them: a port of
// lib/ruby/stdlib/time.rb of JRuby 9.1.15.0 (Ruby 2.3; its 2-clause BSD notice is
// LICENSE-ruby.txt at the root of this repository): make_time, zone_offset, apply_offset and
// force_zone!, with what
// Time.utc and Time.local make of their fields. Date._parse is RubyDateParse; Date._strptime is
// embulk's own port of it (RubyDateTimeFormatter.parseUnresolved).
//
// The "current time" every fill-in comes from is `now`, and "local time" is `local`: the clock
// as the value is read (ruby: Time.now) and the JVM's zone.
final class RubyTime {
  private RubyTime() {}

  // Time.parse(date, now): the time, with the offset ruby's force_zone! leaves it in.
  static OffsetDateTime parse(String date, Instant now, ZoneId local) {
    RubyDateParse.Bag d = RubyDateParse.parse(date, true);
    return makeTime(
        date, d.year, d.mon, d.mday, d.hour, d.min, d.sec, d.secFraction, d.zone, now, local);
  }

  // Time.strptime(date, format, now), with Date._strptime read by embulk's port of it.
  static OffsetDateTime strptime(
      String date, RubyDateTimeFormatter format, Instant now, ZoneId local) {
    TemporalAccessor d = format.parseUnresolved(date);
    String zone = d.query(RubyTemporalQueries.zone());
    if (d.isSupported(ChronoField.INSTANT_SECONDS)) {
      // %s, %Q: Time.at(seconds, usec), in local time, or forced into the zone read. The seconds
      // of a %Q carry its milliseconds, and usec is a fraction read beside either (%N, %L),
      // taken off for a time before 1970.
      long seconds = d.getLong(ChronoField.INSTANT_SECONDS);
      long nanos =
          d.isSupported(ChronoField.NANO_OF_SECOND) ? d.getLong(ChronoField.NANO_OF_SECOND) : 0;
      if (seconds < 0) {
        nanos = -nanos;
      }
      if (d.isSupported(RubyChronoFields.INSTANT_MILLIS)) {
        nanos += Math.floorMod(d.getLong(RubyChronoFields.INSTANT_MILLIS), 1000L) * 1000000L;
      }
      Instant t = Instant.ofEpochSecond(seconds, nanos);
      if (zone != null) {
        ZoneOffset off = zoneOffset(zone, now.atZone(local).getYear(), local);
        return t.atOffset(forceZone(t, zone, off, local));
      }
      return t.atZone(local).toOffsetDateTime();
    }
    Long year = d.isSupported(ChronoField.YEAR) ? d.getLong(ChronoField.YEAR) : null;
    Integer mon = field(d, ChronoField.MONTH_OF_YEAR);
    Integer mday = field(d, ChronoField.DAY_OF_MONTH);
    Integer hour = field(d, ChronoField.HOUR_OF_DAY);
    if (hour != null && hour == 0) {
      // Date._strptime hands an hour of 24 on as it is; embulk's port turns it into 0 with a day
      // in excess.
      java.time.Period excess = d.query(DateTimeFormatter.parsedExcessDays());
      if (excess != null && excess.getDays() == 1) {
        hour = 24;
      }
    }
    Integer min = field(d, ChronoField.MINUTE_OF_HOUR);
    Integer sec = field(d, ChronoField.SECOND_OF_MINUTE);
    if (sec != null && Boolean.TRUE.equals(d.query(DateTimeFormatter.parsedLeapSecond()))) {
      sec = 60;
    }
    Long fraction =
        d.isSupported(ChronoField.NANO_OF_SECOND) ? d.getLong(ChronoField.NANO_OF_SECOND) : null;
    return makeTime(date, year, mon, mday, hour, min, sec, fraction, zone, now, local);
  }

  private static Integer field(TemporalAccessor d, ChronoField f) {
    return d.isSupported(f) ? d.get(f) : null;
  }

  // make_time(date, year, mon, day, hour, min, sec, sec_fraction, zone, now)
  static OffsetDateTime makeTime(
      String date,
      Long year,
      Integer mon,
      Integer day,
      Integer hour,
      Integer min,
      Integer sec,
      Long secFraction,
      String zone,
      Instant nowInstant,
      ZoneId local) {
    if (year == null
        && mon == null
        && day == null
        && hour == null
        && min == null
        && sec == null
        && secFraction == null) {
      throw error(date, String.format("no time information in \"%s\"", date));
    }

    ZonedDateTime nowLocal = nowInstant.atZone(local);
    long offYear = year != null ? year : nowLocal.getYear();
    ZoneOffset off = zone != null ? zoneOffset(zone, offYear, local) : null;

    // now.getlocal(off), or now.getlocal: the current time in the zone the value is in.
    ZonedDateTime now = off != null ? nowInstant.atZone(off) : nowLocal;

    Long nanos = secFraction;

    // The fields above the first one read are the current time's.
    do {
      if (year != null) {
        break;
      }
      year = (long) now.getYear();
      if (mon != null) {
        break;
      }
      mon = now.getMonthValue();
      if (day != null) {
        break;
      }
      day = now.getDayOfMonth();
      if (hour != null) {
        break;
      }
      hour = now.getHour();
      if (min != null) {
        break;
      }
      min = now.getMinute();
      if (sec != null) {
        break;
      }
      sec = now.getSecond();
      if (secFraction != null) {
        break;
      }
      nanos = (long) now.getNano();
    } while (false);

    if (mon == null) {
      mon = 1;
    }
    if (day == null) {
      day = 1;
    }
    if (hour == null) {
      hour = 0;
    }
    if (min == null) {
      min = 0;
    }
    if (sec == null) {
      sec = 0;
    }
    if (nanos == null) {
      nanos = 0L;
    }

    if (year != offYear) {
      off = zone != null ? zoneOffset(zone, year, local) : null;
    }

    if (off != null) {
      long[] f = applyOffset(year, mon, day, hour, min, sec, off.getTotalSeconds());
      LocalDateTime t =
          utc(date, f[0], (int) f[1], (int) f[2], (int) f[3], (int) f[4], (int) f[5], nanos);
      Instant instant = t.toInstant(ZoneOffset.UTC);
      return instant.atOffset(forceZone(instant, zone, off, local));
    }
    // Time.local: the fields in the local zone, moved out of a daylight-saving gap as Time
    // moves them.
    LocalDateTime t = utc(date, year, mon, day, hour, min, sec, nanos);
    return t.atZone(local).toOffsetDateTime();
  }

  // Time.utc(year, mon, day, hour, min, sec, usec) as JRuby makes it: the fields checked for
  // their ranges (a day up to 31 whatever the month, an hour of 24 only on the hour, a second of
  // 60), then counted on from the first of January, so that a day past the end of the month, an
  // hour of 24 and a 60th second roll over.
  static LocalDateTime utc(
      String date, long year, int mon, int day, int hour, int min, int sec, long nanos) {
    if (mon < 1 || mon > 12) {
      throw error(date, "Argument out of range: for month: " + mon);
    }
    if ((day < 1 || day > 31)
        || (hour < 0 || hour > 24)
        || (hour == 24 && (min > 0 || sec > 0))
        || (min < 0 || min > 59)
        || (sec < 0 || sec > 60)) {
      throw error(date, "argument out of range.");
    }
    try {
      return LocalDateTime.of(Math.toIntExact(year), 1, 1, 0, 0)
          .plusMonths(mon - 1)
          .plusDays(day - 1)
          .plusHours(hour)
          .plusMinutes(min)
          .plusSeconds(sec)
          .plusNanos(nanos);
    } catch (DateTimeException | ArithmeticException e) {
      throw error(date, "time out of range");
    }
  }

  // apply_offset(year, mon, day, hour, min, sec, off): the fields moved back by the offset, so
  // that Time.utc of them is the instant; day by day across a month's end, with Time.local's
  // month lengths.
  static long[] applyOffset(long year, int mon, int day, int hour, int min, int sec, int off) {
    if (off < 0) {
      off = -off;
      int o = off % 60;
      off = off / 60;
      if (o != 0) {
        sec += o;
        o = sec / 60;
        sec = sec % 60;
        off += o;
      }
      o = off % 60;
      off = off / 60;
      if (o != 0) {
        min += o;
        o = min / 60;
        min = min % 60;
        off += o;
      }
      o = off % 24;
      off = off / 24;
      if (o != 0) {
        hour += o;
        o = hour / 24;
        hour = hour % 24;
        off += o;
      }
      if (off != 0) {
        day += off;
        Integer days = monthDays(year, mon);
        if (days != null && days < day) {
          mon += 1;
          if (12 < mon) {
            mon = 1;
            year += 1;
          }
          day = 1;
        }
      }
    } else if (0 < off) {
      int o = off % 60;
      off = off / 60;
      if (o != 0) {
        sec -= o;
        o = Math.floorDiv(sec, 60);
        sec = Math.floorMod(sec, 60);
        off -= o;
      }
      o = off % 60;
      off = off / 60;
      if (o != 0) {
        min -= o;
        o = Math.floorDiv(min, 60);
        min = Math.floorMod(min, 60);
        off -= o;
      }
      o = off % 24;
      off = off / 24;
      if (o != 0) {
        hour -= o;
        o = Math.floorDiv(hour, 24);
        hour = Math.floorMod(hour, 24);
        off -= o;
      }
      if (off != 0) {
        day -= off;
        if (day < 1) {
          mon -= 1;
          if (mon < 1) {
            year -= 1;
            mon = 12;
          }
          // A month out of the table (nil in ruby) is a day of 1 to Time.utc, which refuses
          // the month anyway.
          Integer days = monthDays(year, mon);
          day = days == null ? 1 : days;
        }
      }
    }
    return new long[] {year, mon, day, hour, min, sec};
  }

  private static final int[] LEAP_YEAR_MONTH_DAYS = {
    31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31
  };
  private static final int[] COMMON_YEAR_MONTH_DAYS = {
    31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31
  };

  // month_days(y, m): LeapYearMonthDays[m-1] or CommonYearMonthDays[m-1], indexed as ruby indexes
  // an array, since Date._parse leaves a month of 0 or 13 as it is: -1 is the last element (31
  // for a month of 0), past either end nil.
  private static Integer monthDays(long y, int m) {
    boolean leap = ((y % 4 == 0) && (y % 100 != 0)) || (y % 400 == 0);
    int[] days = leap ? LEAP_YEAR_MONTH_DAYS : COMMON_YEAR_MONTH_DAYS;
    int i = m - 1 < 0 ? m - 1 + days.length : m - 1;
    return 0 <= i && i < days.length ? days[i] : null;
  }

  // Time.zone_offset(zone, year): the offset of a zone as written after a time, or null for one
  // Time doesn't know, which it then reads as local time. [+-]hh:mm, [+-]hhmm or [+-]hh, one of
  // Time::ZoneOffset's abbreviations, or the local zone's own name (its standard or daylight
  // one, with that period's offset).
  static ZoneOffset zoneOffset(String zone, long year, ZoneId local) {
    String upper = upcase(zone);
    try {
      // [+-]hh:mm, [+-]hhmm, [+-]hh: the same grammar Timezones reads a `timezone` with.
      ZoneOffset numeric = Timezones.numericOffset(upper);
      if (numeric != null) {
        return numeric;
      }
    } catch (DateTimeException e) {
      // Ruby takes any offset here and fails in Time; java.time holds up to 18 hours.
      throw new DateTimeParseException("zone offset out of range: " + zone, zone, 0, e);
    }
    Integer hours = Timezones.hoursOfAbbreviation(upper);
    if (hours != null) {
      return ZoneOffset.ofHours(hours);
    }
    for (int month : new int[] {1, 7}) {
      LocalDateTime first;
      try {
        first = LocalDateTime.of(Math.toIntExact(year), month, 1, 0, 0);
      } catch (DateTimeException | ArithmeticException e) {
        break;
      }
      ZonedDateTime t = first.atZone(local);
      boolean daylight = local.getRules().isDaylightSavings(t.toInstant());
      String name =
          TimeZone.getTimeZone(local).getDisplayName(daylight, TimeZone.SHORT, Locale.ENGLISH);
      if (upcase(name).equals(upper)) {
        return t.getOffset();
      }
    }
    return null;
  }

  // String#upcase of ruby 2.3: the ASCII letters only, so that a long s (ſ) stays what it is.
  private static String upcase(String s) {
    StringBuilder upper = new StringBuilder(s.length());
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      upper.append('a' <= c && c <= 'z' ? (char) (c - 'a' + 'A') : c);
    }
    return upper.toString();
  }

  private static final Pattern UTC_ZONE =
      Pattern.compile("-00:00|-0000|-00|UTC|Z|UT", Pattern.CASE_INSENSITIVE);

  // force_zone!(t, zone, offset): the offset the time is shown in, which is what its wall clock
  // is read back from: UTC for a zone that means it, the local zone where its offset at `t` is
  // the one read (the same wall clock either way), the offset itself otherwise, local time for
  // a zone Time doesn't know.
  static ZoneOffset forceZone(Instant t, String zone, ZoneOffset offset, ZoneId local) {
    if (UTC_ZONE.matcher(zone).matches()) {
      return ZoneOffset.UTC;
    }
    if (offset != null) {
      return offset;
    }
    return local.getRules().getOffset(t);
  }

  private static DateTimeParseException error(String date, String message) {
    return new DateTimeParseException(message, date, 0);
  }
}
