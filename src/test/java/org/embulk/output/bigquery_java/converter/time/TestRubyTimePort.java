package org.embulk.output.bigquery_java.converter.time;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.embulk.util.rubytime.RubyDateTimeFormatter;
import org.junit.Test;

// The port of Time.parse and Time.strptime against the ruby plugin's own runtime: every case of
// ruby_time/expected.tsv, with the value JRuby 9.1 gives it (generated there by
// ruby_time/generate.rb, see it for how). The current time and the local zone are the generator's.
public class TestRubyTimePort {
  private static final Instant NOW = Instant.parse("2020-05-01T00:00:00Z");
  private static final ZoneId LOCAL = ZoneId.of("Asia/Tokyo");
  // "%Y-%m-%d %H:%M:%S.%6N %:z", the year as ruby writes it (no sign for a positive one).
  private static final DateTimeFormatter FORMAT =
      new DateTimeFormatterBuilder()
          .appendValue(ChronoField.YEAR, 4, 9, SignStyle.NORMAL)
          .appendPattern("-MM-dd HH:mm:ss.SSSSSS xxx")
          .toFormatter();

  // Where this port is not ruby, on purpose: the value expected here instead of JRuby's.
  private static final Map<String, String> KNOWN_DIFFERENCES = new HashMap<>();

  static {
    // JRuby's Time.at(Rational) goes through a float, which makes .123999 of 123 milliseconds;
    // the milliseconds are kept as they are here.
    KNOWN_DIFFERENCES.put("strptime\t1588374000123\t%Q", "2020-05-02 08:00:00.123000 +09:00");
  }

  @Test
  public void testEveryCaseReadsAsRubyReadsIt() throws IOException {
    List<String> mismatches = new ArrayList<>();
    int count = 0;
    try (BufferedReader in =
        new BufferedReader(
            new InputStreamReader(
                getClass().getResourceAsStream("/ruby_time/expected.tsv"),
                StandardCharsets.UTF_8))) {
      String line;
      while ((line = in.readLine()) != null) {
        String[] fields = line.split("\t", -1);
        String kind = fields[0];
        String text = fields[1];
        String format = fields[2];
        String expected =
            KNOWN_DIFFERENCES.getOrDefault(kind + "\t" + text + "\t" + format, fields[3]);
        String actual;
        try {
          OffsetDateTime t =
              kind.equals("parse")
                  ? RubyTime.parse(text, NOW, LOCAL)
                  : RubyTime.strptime(
                      text,
                      RubyDateTimeFormatter.ofPattern(format.replaceFirst("^ruby:", "")),
                      NOW,
                      LOCAL);
          actual = t.format(FORMAT);
        } catch (DateTimeParseException e) {
          actual = "ERR";
        }
        count++;
        if (!actual.equals(expected)) {
          mismatches.add(
              String.format(
                  "%s %s%s: ruby %s, java %s",
                  kind, text, format.isEmpty() ? "" : " [" + format + "]", expected, actual));
        }
      }
    }
    assertTrue(count > 100);
    assertEquals(String.join("\n", mismatches), 0, mismatches.size());
  }
}
