package org.embulk.output.bigquery_java.converter.time;

import java.time.DateTimeException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import org.embulk.util.timestamp.LegacyDateTimeZones;

// A `timezone` of the task (default_timezone, a column option's, a nested field's) as ruby's
// TimeWithZone.zone_offset takes it: an offset as [+-]hh, [+-]hhmm or [+-]hh:mm, a region name
// with a slash in it (TZInfo), or one of Time::ZoneOffset's abbreviations, in that case. The one
// place the rule lives, so that the transaction's check (BigqueryConfigValidator) and the
// reading of values agree on what a timezone is. Ruby's rules first, so that PDT is -07:00 as
// ruby has it, not the -08:00 of embulk's own zone table; then, for a name ruby refuses (JST),
// embulk's table, which this plugin always took: a difference from ruby on purpose, so that a
// configuration that ran keeps running.
public final class Timezones {
  private Timezones() {}

  private static final Pattern NUMERIC = Pattern.compile("[+-]\\d\\d(:?\\d\\d)?");
  private static final Pattern NAME = Pattern.compile("[^/]+/[^/]+(/[^/]+)?");

  // Time::ZoneOffset: UTC, ISO 8601's Z, RFC 822's names, and the military zones (no J).
  private static final Map<String, Integer> ZONE_OFFSET = new HashMap<>();

  static {
    ZONE_OFFSET.put("UTC", 0);
    ZONE_OFFSET.put("Z", 0);
    ZONE_OFFSET.put("UT", 0);
    ZONE_OFFSET.put("GMT", 0);
    ZONE_OFFSET.put("EST", -5);
    ZONE_OFFSET.put("EDT", -4);
    ZONE_OFFSET.put("CST", -6);
    ZONE_OFFSET.put("CDT", -5);
    ZONE_OFFSET.put("MST", -7);
    ZONE_OFFSET.put("MDT", -6);
    ZONE_OFFSET.put("PST", -8);
    ZONE_OFFSET.put("PDT", -7);
    String military = "ABCDEFGHIKLM";
    for (int i = 0; i < military.length(); i++) {
      ZONE_OFFSET.put(String.valueOf(military.charAt(i)), i + 1);
    }
    military = "NOPQRSTUVWXY";
    for (int i = 0; i < military.length(); i++) {
      ZONE_OFFSET.put(String.valueOf(military.charAt(i)), -(i + 1));
    }
  }

  // An offset as ruby's Time.zone_offset takes it, [+-]hh, [+-]hhmm or [+-]hh:mm, or null for
  // anything else; one java.time can't hold (past 18 hours) throws its DateTimeException.
  static ZoneOffset numericOffset(String zone) {
    return NUMERIC.matcher(zone).matches() ? ZoneOffset.of(zone) : null;
  }

  // Time::ZoneOffset's hours for an abbreviation, in upper case, or null: the table ruby's
  // Time.zone_offset looks a name up in too.
  static Integer hoursOfAbbreviation(String zone) {
    return ZONE_OFFSET.get(zone);
  }

  // A timezone neither rule takes is a TimeOptionException, told as ruby tells it; the validator
  // raises it as the ConfigException it is, before any value is read.
  public static ZoneId zoneId(String timezone) {
    try {
      ZoneOffset offset = numericOffset(timezone);
      if (offset != null) {
        return offset;
      }
    } catch (DateTimeException e) {
      // Ruby takes any hours here; java.time holds up to 18. Not a format error.
      throw new TimeOptionException(
          String.format("timezone offset is out of range: %s", timezone), e);
    }
    if (NAME.matcher(timezone).matches()) {
      try {
        return ZoneId.of(timezone);
      } catch (DateTimeException e) {
        throw invalid(timezone, e);
      }
    }
    // In upper case: ruby's gem refuses `pdt`, which would fall to embulk's table below (where
    // PDT is its -08:00 alias and pdt the -07:00 of ruby's zone tab underneath); looked up here
    // in upper case, PDT and pdt are both ruby's -07:00: one name, one offset. A single letter
    // (`m`) is a military zone here as it is in embulk's table, with the same offset either way.
    Integer hours = ZONE_OFFSET.get(timezone.toUpperCase(Locale.ROOT));
    if (hours != null) {
      return ZoneOffset.ofHours(hours);
    }
    // Not what ruby takes: what embulk's own table makes of it, if anything (JST, jst, utc, +9).
    // The table throws on an empty name instead of returning null; the same error either way.
    ZoneId known;
    try {
      known = LegacyDateTimeZones.toZoneId(timezone);
    } catch (RuntimeException e) {
      throw invalid(timezone, e);
    }
    if (known == null) {
      throw invalid(timezone, null);
    }
    return known;
  }

  private static TimeOptionException invalid(String timezone, Throwable cause) {
    return new TimeOptionException(
        String.format("timezone format is invalid: %s", timezone), cause);
  }
}
