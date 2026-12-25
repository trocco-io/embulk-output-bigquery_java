package org.embulk.output.bigquery_java.config;

import static org.embulk.output.bigquery_java.config.BigqueryConfigValidator.validateRetrySettings;
import static org.embulk.output.bigquery_java.config.BigqueryConfigValidator.validateTimeouts;
import static org.embulk.output.bigquery_java.util.PluginTaskUtil.columnOption;
import static org.embulk.output.bigquery_java.util.PluginTaskUtil.columnOptionWithTimezone;
import static org.junit.Assert.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.embulk.config.ConfigException;
import org.embulk.config.ConfigSource;
import org.embulk.spi.Column;
import org.embulk.spi.Schema;
import org.embulk.spi.type.Type;
import org.embulk.spi.type.Types;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

public class TestBigqueryConfigValidator extends BigqueryConfigTestBase {
  @Test
  public void validateMode() {
    ConfigSource config = loadYamlResource("base.yml");
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    BigqueryConfigValidator.validateMode(task);

    assertEquals("replace", task.getMode());
  }

  @Test(expected = ConfigException.class)
  public void validateMode_invalid_configException() {
    ConfigSource config = loadYamlResource("base.yml");
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    task.setMode("foo");
    BigqueryConfigValidator.validateMode(task);
  }

  @Test(expected = ConfigException.class)
  public void validateMode_replaceBackup_configException() {
    // Known to Mode (so setTempTable and the auto_create_table check already follow ruby), but
    // not implemented yet.
    BigqueryConfigValidator.validateMode(taskWith(c -> c.set("mode", "replace_backup")));
  }

  @Test
  public void normalize_lowerCasesMode() {
    // Ruby does task['mode'].downcase in configure, so `mode: Replace` is accepted.
    PluginTask task = taskWith(c -> c.set("mode", "Replace"));
    BigqueryConfigValidator.normalize(task);
    assertEquals("replace", task.getMode());
    BigqueryConfigValidator.validate(task, STRING_COLUMNS);
  }

  @Test
  public void validate_rejectsAnUnknownTimePartitioningType() {
    // Checked with the rest of the config, before any table is touched: delete_in_advance would
    // otherwise delete the destination table and only then fail to create it again.
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () ->
                BigqueryConfigValidator.validate(
                    taskWith(
                        c -> {
                          c.getNestedOrSetEmpty("time_partitioning").set("type", "WEEK");
                          return c;
                        }),
                    STRING_COLUMNS));
    assertTrue(e.getMessage().contains("time_partitioning.type"));
  }

  // The MERGE statement can't name a partition, so the run would fail after the load: refused
  // with the rest of the config, before any table is made.
  @Test
  public void validate_rejectsMergeWithAPartitionDecorator() {
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () ->
                BigqueryConfigValidator.validate(
                    taskWith(c -> c.set("mode", "merge").set("table", "table$20160929")),
                    STRING_COLUMNS));
    assertEquals(
        "`mode: merge` does not support a partition decorator on `table`: table$20160929",
        e.getMessage());
    // A decorator still to be expanded is one too.
    assertThrows(
        ConfigException.class,
        () ->
            BigqueryConfigValidator.validate(
                taskWith(c -> c.set("mode", "merge").set("table", "table$%Y%m%d")),
                STRING_COLUMNS));
  }

  // Only merge: the modes that copy or load take a partition, and merge takes a plain table.
  @Test
  public void validate_acceptsAPartitionDecoratorInTheOtherModesAndMergeWithoutOne() {
    for (String mode : new String[] {"replace", "append", "append_direct", "delete_in_advance"}) {
      BigqueryConfigValidator.validate(
          taskWith(c -> c.set("mode", mode).set("table", "table$20160929")), STRING_COLUMNS);
    }
    BigqueryConfigValidator.validate(
        taskWith(c -> c.set("mode", "merge").set("table", "table")), STRING_COLUMNS);
    // A `$` at the end is no decorator.
    BigqueryConfigValidator.validate(
        taskWith(c -> c.set("mode", "merge").set("table", "table$")), STRING_COLUMNS);
  }

  @Test
  public void validate_acceptsAKnownTimePartitioningType() {
    BigqueryConfigValidator.validate(
        taskWith(
            c -> {
              c.getNestedOrSetEmpty("time_partitioning").set("type", "day");
              return c;
            }),
        STRING_COLUMNS);
  }

  @Test(expected = ConfigException.class)
  public void validate_isCaseSensitiveWithoutNormalize() {
    // The lower-casing happens once in normalize(); validate() only reads the task and expects
    // canonical input.
    BigqueryConfigValidator.validate(taskWith(c -> c.set("mode", "Replace")), STRING_COLUMNS);
  }

  @Test
  public void validateModeAndAutoCreteTable() {
    ConfigSource config = loadYamlResource("base.yml");
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    BigqueryConfigValidator.validateModeAndAutoCreteTable(task);

    assertEquals("replace", task.getMode());
    assertTrue(task.getAutoCreateTable());
  }

  @Test
  public void validateModeAndAutoCreteTable_autoCreateTable_False_configException() {
    ConfigSource config = loadYamlResource("base.yml");
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    task.setAutoCreateTable(false);
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () -> BigqueryConfigValidator.validateModeAndAutoCreteTable(task));
    assertEquals("`mode: replace` requires `auto_create_table: true`", e.getMessage());
  }

  @Test
  public void validateModeAndAutoCreteTable_replaceBackup_autoCreateTable_False_configException() {
    ConfigSource config = loadYamlResource("base.yml");
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    task.setMode("replace_backup");
    task.setAutoCreateTable(false);
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () -> BigqueryConfigValidator.validateModeAndAutoCreteTable(task));
    assertEquals("`mode: replace_backup` requires `auto_create_table: true`", e.getMessage());
  }

  @Test
  public void validateRetrySettings_defaultsAreValid() {
    validateRetrySettings(taskWith(c -> c));
  }

  @Test
  public void validateRetrySettings_negativeRetries_configException() {
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () -> validateRetrySettings(taskWith(c -> c.set("retries", -1))));
    assertTrue(e.getMessage().contains("`retries`"));
  }

  @Test(expected = ConfigException.class)
  public void validateRetrySettings_maxIntRetries_configException() {
    validateRetrySettings(taskWith(c -> c.set("retries", Integer.MAX_VALUE)));
  }

  @Test(expected = ConfigException.class)
  public void validateRetrySettings_multiplierBelowOne_configException() {
    validateRetrySettings(taskWith(c -> c.set("retry_delay_multiplier", 0.5)));
  }

  @Test(expected = ConfigException.class)
  public void validateRetrySettings_multiplierNaN_configException() {
    validateRetrySettings(taskWith(c -> c.set("retry_delay_multiplier", Double.NaN)));
  }

  @Test(expected = ConfigException.class)
  public void validateRetrySettings_maxDelayShorterThanInitial_configException() {
    validateRetrySettings(
        taskWith(c -> c.set("retry_initial_delay_sec", 10).set("retry_max_delay_sec", 5)));
  }

  @Test
  public void validateRetrySettings_jobRetryWaitOverflow_configException() {
    // 2147484 = BigqueryConfigValidator.MAX_TIMEOUT_SEC + 1 (Integer.MAX_VALUE / 1000 + 1)
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () -> validateRetrySettings(taskWith(c -> c.set("job_retry_max_wait_sec", 2147484))));
    assertTrue(e.getMessage().contains("`job_retry_max_wait_sec`"));
  }

  @Test
  public void validateTimeouts_defaultsAreValid() {
    validateTimeouts(taskWith(c -> c));
  }

  @Test
  public void validateTimeouts_negativeOpenTimeout_configException() {
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () -> validateTimeouts(taskWith(c -> c.set("open_timeout_sec", -1))));
    assertTrue(e.getMessage().contains("`open_timeout_sec`"));
  }

  @Test
  public void validateTimeouts_readPlusSendOverflow_configException() {
    // Each value fits on its own; only the folded sum exceeds Integer.MAX_VALUE milliseconds.
    // 2147483 = BigqueryConfigValidator.MAX_TIMEOUT_SEC (Integer.MAX_VALUE / 1000)
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () ->
                validateTimeouts(
                    taskWith(c -> c.set("read_timeout_sec", 2147483).set("send_timeout_sec", 1))));
    assertTrue(e.getMessage().contains("read_timeout_sec + send_timeout_sec"));
  }

  @Test
  public void validateTimeouts_readPlusSendOverflowViaDeprecatedTimeoutSec_configException() {
    // The folded sum is checked on the resolved read timeout, so the deprecated alias counts too.
    // 2147483 = BigqueryConfigValidator.MAX_TIMEOUT_SEC (Integer.MAX_VALUE / 1000)
    ConfigException e =
        assertThrows(
            ConfigException.class,
            () ->
                validateTimeouts(
                    taskWith(c -> c.set("timeout_sec", 2147483).set("send_timeout_sec", 1))));
    assertTrue(e.getMessage().contains("read_timeout_sec + send_timeout_sec"));
  }

  @Test
  public void validateTimeouts_acceptsMaxValues() {
    // 2147483 = BigqueryConfigValidator.MAX_TIMEOUT_SEC (Integer.MAX_VALUE / 1000)
    validateTimeouts(
        taskWith(
            c ->
                c.set("open_timeout_sec", 2147483)
                    .set("read_timeout_sec", 2147483)
                    .set("send_timeout_sec", 0)));
  }

  @Test
  public void validateTimeouts_deprecatedTimeoutSecIsAccepted() {
    validateTimeouts(taskWith(c -> c.set("timeout_sec", 34)));
  }

  @Test(expected = ConfigException.class)
  public void validate_runsRetryAndTimeoutChecks() {
    BigqueryConfigValidator.validate(taskWith(c -> c.set("retries", -1)), STRING_COLUMNS);
  }

  // Ruby checks every timezone, nested fields included, when the transaction makes the
  // converters, whatever the column's type: an unknown one fails before anything is read.
  @Test
  public void validateTimeOptions_timezones() {
    validateTimeOptions(c -> c.set("default_timezone", "Asia/Tokyo"));
    validateOptions(
        columnOptionWithTimezone("s", "STRING", "+09:00"),
        nested(columnOptionWithTimezone("ts", "TIMESTAMP", "UTC")));
  }

  // What the converters would refuse on the first value is a ConfigException in the transaction,
  // with the name in the message: a timezone ruby's TimeWithZone doesn't take (the default's, a
  // column's of any type, a nested field's), a java: letter DateTimeFormatter doesn't know, a
  // java: zone letter that isn't an offset, a pattern that reads no field of a time.
  @Test
  public void validateTimeOptions_refusesWhatTheConvertersWouldRefuse() {
    refuses("Asia/Tokyoo", c -> c.set("default_timezone", "Asia/Tokyoo"));
    refusesOption("Asia/Tokyoo", columnOptionWithTimezone("s", "STRING", "Asia/Tokyoo"));
    refusesOption("Asia/Tokyoo", nested(columnOptionWithTimezone("t", "TIMESTAMP", "Asia/Tokyoo")));
    refuses("java:yyyy-MM-dd bb", () -> validateDefault("java:yyyy-MM-dd bb"));
    refusesOption("java:yyyy bb", nested(optionWithFormat("ts", "TIMESTAMP", "java:yyyy bb")));
    refusesFormat("Non-offset zone IDs", "java:uuuu-MM-dd HH:mm:ss VV");
    refusesFormat("Non-offset zone IDs", "java:uuuu-MM-dd z");
    refusesFormat("no field of a time", "%Z");
    refusesFormat("no field of a time", "%%");
    // A java: pattern reading no field is embulk's to read: it fills in 1970-01-01 00:00.
    validateOptions(optionWithFormat("ts", "TIMESTAMP", "java:'x'"));
    // A STRING on a string column never uses its pattern, so %Z there is fine.
    validateOptions(optionWithFormat("s", "STRING", "%Z"));
  }

  // A timestamp_format embulk's parser can't build fails the run before anything is read: a
  // java: pattern with an unknown letter. A plain pattern always builds, as it does in ruby.
  @Test
  public void validateTimeOptions_timestampFormats() {
    validateDefault("%Y-%m-%d %H:%M:%S.%6N %:z");
    validateOptions(
        optionWithFormat("t", "TIMESTAMP", "%Y/%m/%d %H:%M:%S"),
        optionWithFormat("j", "TIMESTAMP", "java:yyyy/MM/dd HH:mm:ss"),
        optionWithFormat("q", "TIMESTAMP", "%Q"),
        optionWithFormat("x", "TIMESTAMP", "java:uuuu-MM-dd HH:mm:ss XXX 'VV'"));
    // The E and O modifiers are passed over to the letter they modify.
    validateOptions(optionWithFormat("t", "TIMESTAMP", "%EY-%Om-%Od %OH:%OM"));
  }

  // A value is read with an option's timestamp_format only on a string column: on a timestamp
  // column the pattern is written with at most, so the parser's rules are not for it there.
  @Test
  public void validateTimeOptions_aTimestampColumnsPatternOnlyHasToBuild() {
    Map<String, Object> option = optionWithFormat("ts", "TIMESTAMP", "java:yyyy-MM-dd HH:mm:ss z");
    validateIn(schema(Types.TIMESTAMP, "ts"), option);
    assertThrows(ConfigException.class, () -> validateIn(schema(Types.STRING, "ts"), option));
    // One the schema doesn't have at all is not read with either.
    validateIn(schema(Types.STRING, "other"), option);
  }

  // A column option's type is taken exactly, as the visitors take it: `record` is no RECORD, so
  // its fields are never looked at; a nested field's type in any case, as its converter has it.
  @Test
  public void validateTimeOptions_typesAsTheConvertersTakeThem() {
    Map<String, Object> badZone = columnOptionWithTimezone("f", "TIMESTAMP", "Asia/Tokyoo");
    validateOptions(record("s", "record", badZone));
    Map<String, Object> lowerType = optionWithFormat("f", "timestamp", "java:yyyy z");
    refusesOption("Non-offset zone IDs", record("s", "RECORD", lowerType));
  }

  // An option of a column the schema doesn't have, and the fields of an option that isn't a
  // RECORD, are never looked at, as ruby makes no converter for them.
  @Test
  public void validateTimeOptions_anOptionOfNoColumnOfTheSchemaIsNotChecked() {
    Map<String, Object> badZone = columnOptionWithTimezone("f", "TIMESTAMP", "Asia/Tokyoo");
    validateOptions(columnOptionWithTimezone("gone", "TIMESTAMP", "Asia/Tokyoo"));
    validateOptions(record("s", "STRING", badZone));
  }

  // A pattern that is neither read nor written is never looked at, as in ruby: a timestamp
  // column's TIMESTAMP (its writer has a fixed one), a boolean column's, a string column's STRING.
  // One a timestamp column's STRING is written with has to build.
  @Test
  public void validateTimeOptions_aPatternThatIsNotUsedIsNotChecked() {
    for (String type : new String[] {"TIMESTAMP", "DATETIME", "DATE"}) {
      Map<String, Object> option = optionWithFormat("c", type, "java:bb");
      validateIn(schema(Types.TIMESTAMP, "c"), option);
      validateIn(schema(Types.BOOLEAN, "c"), option);
    }
    Map<String, Object> string = optionWithFormat("c", "STRING", "java:bb");
    validateIn(schema(Types.STRING, "c"), string);
    assertThrows(ConfigException.class, () -> validateIn(schema(Types.TIMESTAMP, "c"), string));
  }

  // The error names where the value was set: the column option, a nested field by its path, or
  // the default.
  @Test
  public void validateTimeOptions_namesWhereTheRefusedValueWasSet() {
    refuses("(default_timezone)", c -> c.set("default_timezone", "Asia/Tokyoo"));
    refusesOption("(column_options: s)", columnOptionWithTimezone("s", "STRING", "Asia/Tokyoo"));
    refusesOption(
        "(column_options: r.t)", nested(columnOptionWithTimezone("t", "DATE", "Asia/Tokyoo")));
    refusesFormat("(column_options: ts)", "%Z");
    refuses("(default_timestamp_format)", () -> validateDefault("java:yyyy bb"));
    // An option with no timezone of its own reads the default, named as such.
    Map<String, Object> noTimezone = columnOption("s", "STRING", "NULLABLE", null, null);
    refuses(
        "(default_timezone)",
        c -> withOptions(c.set("default_timezone", "Asia/Tokyoo"), noTimezone));
  }

  // default_timezone is read by a column with no timezone of its own, as ruby's converters read
  // it; with one on every column of the schema it is never looked at, so not checked.
  @Test
  public void validateTimeOptions_anUnusedDefaultTimezoneIsNotChecked() {
    Map<String, Object> s = columnOptionWithTimezone("s", "STRING", "UTC");
    Map<String, Object> t = columnOptionWithTimezone("t", "STRING", "UTC");
    PluginTask task = taskWith(c -> withOptions(c.set("default_timezone", "Asia/Tokyoo"), s, t));
    BigqueryConfigValidator.validateTimeOptions(task, schema(Types.STRING, "s", "t"));
    Schema withoutOption = schema(Types.STRING, "s", "t", "d");
    refuses("Asia/Tokyoo", () -> BigqueryConfigValidator.validateTimeOptions(task, withoutOption));
    Map<String, Object> noTimezone = columnOption("t", "STRING", "NULLABLE", null, null);
    refuses(
        "Asia/Tokyoo", c -> withOptions(c.set("default_timezone", "Asia/Tokyoo"), s, noTimezone));
  }

  // A column is converted with its first option: a second one of the same column is never used.
  @Test
  public void validateTimeOptions_aSecondOptionOfAColumnIsNotChecked() {
    Map<String, Object> first = columnOptionWithTimezone("s", "STRING", "UTC");
    Map<String, Object> second = columnOptionWithTimezone("s", "STRING", "Asia/Tokyoo");
    validateTimeOptions(c -> withOptions(c, first, second));
    refuses("Asia/Tokyoo", c -> withOptions(c, second, first));
  }

  // One nothing is written with is never looked at.
  @Test
  public void validateTimeOptions_anUnusedDefaultTimestampFormatIsNotChecked() {
    validateTimeOptions(c -> c.set("default_timestamp_format", "java:yyyy-MM-dd VV bb"));
  }

  // A pattern that only ever formats (default_timestamp_format, a STRING on a timestamp column)
  // has to build, and has no java: zone letter that isn't an offset (V, z): the writer writes
  // from a fixed offset, which embulk's formatter can't name, so such a pattern fails every
  // value. The rules of reading are not for it (it may read nothing).
  @Test
  public void validateTimeOptions_aFormattingOnlyPatternOnlyHasToBuild() {
    validateDefault("java:uuuu-MM-dd XXX");
    validateDefault("%Z");
    refuses("Non-offset zone IDs", () -> validateDefault("java:uuuu-MM-dd HH:mm:ss VV"));
    refuses("Non-offset zone IDs", () -> validateDefault("java:uuuu-MM-dd z"));
    // A string column's STRING is never used, so not even looked at.
    validateOptions(optionWithFormat("s", "STRING", "java:uuuu-MM-dd z"));
    // A DATE's is never looked at, so not even built.
    validateOptions(optionWithFormat("d", "DATE", "java:bb"));
  }

  // The input columns the options above name, all strings: the ones a timestamp_format reads.
  private static final Schema STRING_COLUMNS =
      schema(Types.STRING, "s", "r", "t", "j", "q", "x", "ts", "d");

  private static Schema schema(Type type, String... names) {
    List<Column> columns = new ArrayList<>();
    for (String name : names) {
      columns.add(new Column(columns.size(), name, type));
    }
    return new Schema(columns);
  }

  private void validateTimeOptions(Function<ConfigSource, ConfigSource> setup) {
    BigqueryConfigValidator.validateTimeOptions(taskWith(setup), STRING_COLUMNS);
  }

  // The options, on string columns.
  @SafeVarargs
  private final void validateOptions(Map<String, Object>... options) {
    validateIn(STRING_COLUMNS, options);
  }

  @SafeVarargs
  private final void validateIn(Schema schema, Map<String, Object>... options) {
    BigqueryConfigValidator.validateTimeOptions(taskWith(c -> withOptions(c, options)), schema);
  }

  @SafeVarargs
  private static ConfigSource withOptions(ConfigSource config, Map<String, Object>... options) {
    return config.set("column_options", Arrays.asList(options));
  }

  // default_timestamp_format checked where it is written with: a timestamp column going out as
  // STRING with no timestamp_format of its own.
  private void validateDefault(String format) {
    Map<String, Object> plain = columnOption("w", "STRING", "NULLABLE", null, null);
    PluginTask task = taskWith(c -> withOptions(c.set("default_timestamp_format", format), plain));
    BigqueryConfigValidator.validateTimeOptions(task, schema(Types.TIMESTAMP, "w"));
  }

  // The check fails with a ConfigException naming `message`.
  private static void refuses(String message, ThrowingRunnable check) {
    ConfigException e = assertThrows(message, ConfigException.class, check);
    assertTrue(e.getMessage(), e.getMessage().contains(message));
  }

  private void refuses(String message, Function<ConfigSource, ConfigSource> setup) {
    refuses(message, () -> validateTimeOptions(setup));
  }

  private void refusesOption(String message, Map<String, Object> option) {
    refuses(message, () -> validateOptions(option));
  }

  // A TIMESTAMP option's timestamp_format on a string column, which reads with it.
  private void refusesFormat(String message, String format) {
    refusesOption(message, optionWithFormat("ts", "TIMESTAMP", format));
  }

  private static Map<String, Object> optionWithFormat(String name, String type, String format) {
    Map<String, Object> option = columnOption(name, type, "NULLABLE", null, null);
    option.put("timestamp_format", format);
    return option;
  }

  private static Map<String, Object> record(String name, String type, Map<String, Object> field) {
    return columnOption(name, type, "NULLABLE", null, Arrays.asList(field));
  }

  private static Map<String, Object> nested(Map<String, Object> field) {
    return record("r", "RECORD", field);
  }
}
