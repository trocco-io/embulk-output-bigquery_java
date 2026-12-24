package org.embulk.output.bigquery_java.config;

import static org.embulk.output.bigquery_java.BigqueryUtil.findColumnOption;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import org.embulk.config.ConfigException;
import org.embulk.output.bigquery_java.BigqueryUtil;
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
    validateModeAndPartitionDecorator(task);
    validateTimePartitioning(task);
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
    List<BigqueryColumnOption> options = task.getColumnOptions().orElse(Collections.emptyList());
    // default_timezone is read by a column of the schema with no option (ruby: its converter's
    // initialize); by an option or a nested field with no timezone of its own too, checked with
    // that option below. With an option on every column it is never looked at, and isn't checked.
    boolean defaultTimezoneUsed =
        schema.getColumns().stream()
            .anyMatch(column -> !findColumnOption(column.getName(), options).isPresent());
    if (defaultTimezoneUsed) {
      validateTimezone(defaultTimezone, "default_timezone");
    }
    // default_timestamp_format is written with where a timestamp column goes out as STRING with
    // no timestamp_format of its own; otherwise it is never looked at, and isn't checked.
    boolean defaultWritten =
        schema.getColumns().stream()
            .filter(column -> Types.TIMESTAMP.equals(column.getType()))
            .map(column -> findColumnOption(column.getName(), options))
            .anyMatch(
                option ->
                    option.isPresent()
                        && "STRING".equals(option.get().getType().orElse(null))
                        && !option.get().getTimestampFormat().isPresent());
    if (defaultWritten) {
      validatePattern(task.getDefaultTimestampFormat(), false, "default_timestamp_format");
    }
    forEachOption(
        task,
        schema,
        (option, type, columnType, where) -> {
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
          if (option.getTimezone().isPresent()) {
            validateTimezone(option.getTimezone().get(), where);
          } else if (!defaultTimezoneUsed) {
            // The default, unless checked above already.
            validateTimezone(defaultTimezone, "default_timezone");
          }
          if ((reads || writes) && option.getTimestampFormat().isPresent()) {
            validatePattern(option.getTimestampFormat().get(), reads, where);
          }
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
  // column's is, in a string or a json column). `where` names the option for an error message:
  // `column_options: NAME`, a nested field's with its path (`column_options: NAME.FIELD`).
  private interface OptionCheck {
    void accept(TimeFormatOption option, String type, Type columnType, String where);
  }

  // The timezone as the converters take it; what they refuse is a ConfigException naming `where`
  // it was set.
  private static void validateTimezone(String timezone, String where) throws ConfigException {
    try {
      Timezones.zoneId(timezone);
    } catch (TimeOptionException e) {
      throw configError(e, where);
    }
  }

  // The pattern as embulk's parser takes it, with the rules of reading a value only where a value
  // is read with it (`parses`: TIMESTAMP, DATETIME); for any other option, and for the default,
  // the pattern only has to build, as an embulk timestamp is written out with it.
  private static void validatePattern(String format, boolean parses, String where)
      throws ConfigException {
    try {
      RubyCompatibleTimeParser.checkPattern(format, parses);
    } catch (TimeOptionException e) {
      throw configError(e, where);
    }
  }

  private static ConfigException configError(TimeOptionException e, String where) {
    return new ConfigException(String.format("%s (%s)", e.getMessage(), where), e);
  }

  // The column option each input column is converted with, and every field nested under one,
  // however deep, with its type and its input column's. Ruby makes a converter for a column of the
  // schema only, so an option of any other column is never looked at; nor is a second option of
  // the same column, which the conversion does not use (findColumnOption takes the first).
  private static void forEachOption(PluginTask task, Schema schema, OptionCheck check) {
    List<BigqueryColumnOption> options = task.getColumnOptions().orElse(Collections.emptyList());
    for (Column column : schema.getColumns()) {
      Optional<BigqueryColumnOption> found = findColumnOption(column.getName(), options);
      if (!found.isPresent()) {
        continue;
      }
      BigqueryColumnOption option = found.get();
      String where = "column_options: " + option.getName();
      check.accept(option, option.getType().orElse(null), column.getType(), where);
      if ("RECORD".equals(option.getType().orElse(null))) {
        option.getFields().ifPresent(fields -> forEachField(fields, where, check));
      }
    }
  }

  private static void forEachField(
      List<BigqueryFieldOption> fields, String parent, OptionCheck check) {
    for (BigqueryFieldOption field : fields) {
      String where = parent + "." + field.getName();
      check.accept(field, field.getType(), null, where);
      if (isRecord(field.getType())) {
        field.getFields().ifPresent(nested -> forEachField(nested, where, check));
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

  // A MERGE statement can't name a partition: with a decorator on `table` the run would create
  // the tables, load, and only then fail in the query (as ruby does). Refused here instead,
  // before anything is made.
  public static void validateModeAndPartitionDecorator(PluginTask task) throws ConfigException {
    if ("merge".equals(task.getMode()) && BigqueryUtil.hasPartitionDecorator(task.getTable())) {
      throw new ConfigException(
          String.format(
              "`mode: merge` does not support a partition decorator on `table`: %s",
              task.getTable()));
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
