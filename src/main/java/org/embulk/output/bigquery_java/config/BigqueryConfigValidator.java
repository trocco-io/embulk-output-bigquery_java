package org.embulk.output.bigquery_java.config;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import org.embulk.config.ConfigException;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser;
import org.embulk.output.bigquery_java.converter.time.TimeOptionException;
import org.embulk.output.bigquery_java.converter.time.Timezones;
import org.embulk.spi.Column;
import org.embulk.spi.Schema;
import org.embulk.spi.type.Type;
import org.embulk.spi.type.Types;

public class BigqueryConfigValidator {
  // Every *_sec value ends up as int milliseconds in the Google client or RetryExecutor.
  public static final long MAX_TIMEOUT_SEC = Integer.MAX_VALUE / 1000;

  // Ruby lower-cases `mode` in configure, so `mode: Replace` is accepted there. Fold it once,
  // before validate(), so every later comparison (the validators, setTempTable, autoCreate) sees
  // the canonical spelling instead of each lower-casing on its own. The only step that writes
  // to the task; validate() below only reads it.
  public static void normalize(PluginTask task) {
    task.setMode(task.getMode().toLowerCase(Locale.ROOT));
  }

  public static void validate(PluginTask task, Schema schema) {
    validateMode(task);
    validateModeAndAutoCreteTable(task);
    validateClustering(task);
    validateRetrySettings(task);
    validateTimeouts(task);
    validateTimeOptions(task, schema);
  }

  // Every timezone and timestamp_format of the task, nested fields included, built as the
  // converters build them (RubyCompatibleTimeParser.of), so that what they would refuse on the
  // first value fails the transaction instead, before anything is read or made in BigQuery: a
  // timezone ruby's TimeWithZone doesn't take, a java: pattern with a letter DateTimeFormatter
  // doesn't know or with a zone letter that isn't an offset. Ruby checks the timezone there too
  // (its converters' initialize) but not the pattern (its strptime fails per value), so the
  // pattern check is stricter, and only about what embulk itself refuses, and only for a pattern
  // that is used at all.
  public static void validateTimeOptions(PluginTask task, Schema schema) throws ConfigException {
    String defaultTimezone = task.getDefaultTimezone();
    // default_timestamp_format is written with where a timestamp column goes out as STRING with
    // no timestamp_format of its own; otherwise it is never looked at, and isn't checked.
    boolean defaultWritten =
        task.getColumnOptions().orElse(Collections.emptyList()).stream()
            .anyMatch(
                option ->
                    !option.getTimestampFormat().isPresent()
                        && "STRING".equals(option.getType().orElse(null))
                        && schema.getColumns().stream()
                            .anyMatch(
                                column ->
                                    column.getName().equals(option.getName())
                                        && Types.TIMESTAMP.equals(column.getType())));
    validateTimeOption(
        defaultWritten ? task.getDefaultTimestampFormat() : null, defaultTimezone, false);
    forEachOption(
        task,
        schema,
        (option, type, columnType) -> {
          // A column option's type exactly, as the visitors take it; a nested field's in any
          // case, as its converter upper-cases it.
          BigqueryColumnOptionType timeType = timeTypeOf(type, columnType == null);
          // Only a pattern that is used is checked: one a value is read with, on a string column
          // or in a nested field (the string converter: TIMESTAMP, DATETIME; a DATE is read with
          // Time.parse), with the rules of reading; one an embulk timestamp is written with (a
          // STRING on a timestamp column), as far as it builds. Any other (a DATE's, a timestamp
          // column's TIMESTAMP's, a boolean column's) is never looked at, as in ruby.
          boolean reads =
              (columnType == null || Types.STRING.equals(columnType))
                  && timeType != null
                  && RubyCompatibleTimeParser.readsWithPattern(timeType);
          boolean writes =
              Types.TIMESTAMP.equals(columnType)
                  && timeType != null
                  && RubyCompatibleTimeParser.writesWithPattern(timeType);
          validateTimeOption(
              reads || writes ? option.getTimestampFormat().orElse(null) : null,
              option.getTimezone().orElse(defaultTimezone),
              reads);
        });
  }

  // The option's type as the converters know it (RECORD and STRING included), or null for one
  // they don't (JSON, an unknown one, none).
  private static BigqueryColumnOptionType timeTypeOf(String type, boolean anyCase) {
    if (type == null) {
      return null;
    }
    try {
      return BigqueryColumnOptionType.valueOf(anyCase ? type.toUpperCase(Locale.ROOT) : type);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  // `columnType` is the input column's type, or null for a nested field (read as a string
  // column's is, in a string or a json column).
  private interface OptionCheck {
    void accept(TimeFormatOption option, String type, Type columnType);
  }

  // The timezone as the converters take it, and the pattern as embulk's parser takes it, with
  // the rules of reading a value only where a value is read with it (TIMESTAMP, DATETIME); for
  // any other option, and for the defaults, the pattern only has to build, as an embulk
  // timestamp is written out with it.
  private static void validateTimeOption(String format, String timezone, boolean parses)
      throws ConfigException {
    try {
      Timezones.zoneId(timezone);
      if (format != null) {
        RubyCompatibleTimeParser.checkPattern(format, parses);
      }
    } catch (TimeOptionException e) {
      throw new ConfigException(e.getMessage(), e);
    }
  }

  // Every column option and every field nested under one, however deep, with its type and its
  // input column's.
  private static void forEachOption(PluginTask task, Schema schema, OptionCheck check) {
    for (BigqueryColumnOption option : task.getColumnOptions().orElse(Collections.emptyList())) {
      Type columnType =
          schema.getColumns().stream()
              .filter(column -> column.getName().equals(option.getName()))
              .map(Column::getType)
              .findFirst()
              .orElse(null);
      if (columnType == null) {
        // Ruby makes a converter for a column of the schema only: an option of any other column
        // is never looked at.
        continue;
      }
      check.accept(option, option.getType().orElse(null), columnType);
      if ("RECORD".equals(option.getType().orElse(null))) {
        option.getFields().ifPresent(fields -> forEachField(fields, check));
      }
    }
  }

  private static void forEachField(List<BigqueryFieldOption> fields, OptionCheck check) {
    for (BigqueryFieldOption field : fields) {
      check.accept(field, field.getType(), null);
      if (isRecord(field.getType())) {
        field.getFields().ifPresent(nested -> forEachField(nested, check));
      }
    }
  }

  // Ruby makes the field converters for a RECORD only: `fields` of any other type are never
  // looked at. A nested field's type in any case, as its converter takes it (a column option's is
  // compared exactly, as the visitors compare it).
  private static boolean isRecord(String type) {
    return type != null && type.equalsIgnoreCase("RECORD");
  }

  public static void validateRetrySettings(PluginTask task) throws ConfigException {
    // gax takes maxAttempts = retries + 1, so Integer.MAX_VALUE would overflow, and a negative
    // value would mean "unlimited" to gax but "give up at once" to RetryExecutor.
    if (task.getRetries() < 0 || task.getRetries() == Integer.MAX_VALUE) {
      throw new ConfigException(
          String.format("`retries` must be between 0 and %d", Integer.MAX_VALUE - 1));
    }
    requireSecondsFitInIntMillis("retry_initial_delay_sec", task.getRetryInitialDelaySec());
    requireSecondsFitInIntMillis("retry_max_delay_sec", task.getRetryMaxDelaySec());
    requireSecondsFitInIntMillis("retry_total_timeout_sec", task.getRetryTotalTimeoutSec());
    if (task.getRetryMaxDelaySec() < task.getRetryInitialDelaySec()) {
      throw new ConfigException(
          "`retry_max_delay_sec` must not be shorter than `retry_initial_delay_sec`");
    }
    // NaN compares false against everything, so it has to be rejected explicitly.
    double multiplier = task.getRetryDelayMultiplier();
    if (Double.isNaN(multiplier) || multiplier < 1.0) {
      throw new ConfigException("`retry_delay_multiplier` must be a number of at least 1.0");
    }
    requireSecondsFitInIntMillis("job_retry_initial_wait_sec", task.getJobRetryInitialWaitSec());
    requireSecondsFitInIntMillis("job_retry_max_wait_sec", task.getJobRetryMaxWaitSec());
  }

  public static void validateTimeouts(PluginTask task) throws ConfigException {
    // 0 is accepted: the transport treats it as "no timeout", which is what ruby's httpclient does
    // with 0 too (Timeout.timeout(0) never fires).
    requireSecondsFitInIntMillis("open_timeout_sec", task.getOpenTimeoutSec());
    requireSecondsFitInIntMillis("send_timeout_sec", task.getSendTimeoutSec());
    task.getReadTimeoutSec().ifPresent(v -> requireSecondsFitInIntMillis("read_timeout_sec", v));
    task.getTimeoutSec().ifPresent(v -> requireSecondsFitInIntMillis("timeout_sec", v));
    // The folded value is what the transport actually receives, so it has to fit too.
    requireSecondsFitInIntMillis(
        "read_timeout_sec + send_timeout_sec",
        BigqueryConfigResolver.effectiveReadTimeoutSec(task));
  }

  // HttpTransportOptions silently treats a negative timeout as "unset" (library default 20s) and
  // RetryExecutor sleeps on its waits unchecked, so negative or int-overflowing values are
  // rejected here instead.
  private static void requireSecondsFitInIntMillis(String name, long seconds)
      throws ConfigException {
    if (seconds < 0 || seconds > MAX_TIMEOUT_SEC) {
      throw new ConfigException(
          String.format(
              "`%s` must be between 0 and %d seconds, got %d", name, MAX_TIMEOUT_SEC, seconds));
    }
  }

  public static void validateMode(PluginTask task) throws ConfigException {
    // An unknown mode and a known-but-unimplemented one (replace_backup) are rejected alike.
    if (!Mode.isSupported(task.getMode())) {
      throw new ConfigException(
          String.join(", ", Mode.supportedConfigNames()) + " are supported. Stay tuned!");
    }
  }

  public static void validateModeAndAutoCreteTable(PluginTask task) throws ConfigException {
    if (Mode.requiresAutoCreateTable(task.getMode()) && !task.getAutoCreateTable()) {
      throw new ConfigException(
          String.format("`mode: %s` requires `auto_create_table: true`", task.getMode()));
    }
  }

  public static void validateTimePartitioning(PluginTask task) throws ConfigException {
    if (task.getTimePartitioning().isPresent()) {
      String[] types = {"HOUR", "DAY", "MONTH", "YEAR"};
      if (!Arrays.asList(types)
          .contains(task.getTimePartitioning().get().getType().toUpperCase())) {
        throw new ConfigException(
            "time_partitioning.type: HOUR, DAY, MONTH and YEAR are supported.");
      }
    }
  }

  public static void validateClustering(PluginTask task) throws ConfigException {
    if (task.getClustering().isPresent()) {
      if (!task.getClustering().get().getFields().isPresent()) {
        throw new ConfigException("`clustering` must have `fields` key");
      }
    }
  }
}
