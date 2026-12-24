package org.embulk.output.bigquery_java.converter.time;

import java.time.DateTimeException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

// A `timezone` of the task (default_timezone, a column option's): an offset as [+-]hh, [+-]hhmm
// or [+-]hh:mm, a region name with a slash in it, or UTC. The one place the rule lives, so that
// the transaction's check (BigqueryConfigValidator) and the writing of values agree on what a
// timezone is. Ruby's TimeWithZone.zone_offset takes Time::ZoneOffset's abbreviations too (PDT);
// here any abbreviation but UTC is refused, in the transaction.
public final class Timezones {
  private Timezones() {}

  private static final Pattern NUMERIC = Pattern.compile("[+-]\\d\\d(:?\\d\\d)?");
  private static final Pattern NAME = Pattern.compile("[^/]+/[^/]+(/[^/]+)?");

  // Time::ZoneOffset: UTC, ISO 8601's Z, RFC 822's names, and the military zones (no J). What a
  // zone written in a value is looked up in (RubyTime), not a `timezone`.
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

  // A timezone that is none of the three is a TimeOptionException; the validator raises it as the
  // ConfigException it is, before any value is read.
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
    // The default of default_timezone, and the one name without a slash that is taken.
    if (timezone.equals("UTC")) {
      return ZoneOffset.UTC;
    }
    throw invalid(timezone, null);
  }

  private static TimeOptionException invalid(String timezone, Throwable cause) {
    return new TimeOptionException(
        String.format(
            "timezone format is invalid: %s: an offset (+09:00), a region name (Asia/Tokyo) or UTC"
                + " is taken",
            timezone),
        cause);
  }
}
