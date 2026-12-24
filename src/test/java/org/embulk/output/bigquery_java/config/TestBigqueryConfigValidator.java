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

  // A timezone is an offset, a region name or UTC: the default's and a column's of any type.
  @Test
  public void validateTimeOptions_timezones() {
    validateTimeOptions(c -> c.set("default_timezone", "Asia/Tokyo"));
    validateOptions(
        columnOptionWithTimezone("s", "STRING", "+09:00"),
        columnOptionWithTimezone("ts", "TIMESTAMP", "UTC"));
  }

  // Any other is a ConfigException in the transaction, with the name in the message: a region
  // there is not, and an abbreviation, which ruby takes (PDT) or embulk's own table did (JST).
  @Test
  public void validateTimeOptions_refusesATimezoneThatIsNotTaken() {
    refuses("Asia/Tokyoo", c -> c.set("default_timezone", "Asia/Tokyoo"));
    refuses("JST", c -> c.set("default_timezone", "JST"));
    refusesOption("Asia/Tokyoo", columnOptionWithTimezone("s", "STRING", "Asia/Tokyoo"));
    refusesOption("PDT", columnOptionWithTimezone("s", "STRING", "PDT"));
    refusesOption("JST", columnOptionWithTimezone("ts", "TIMESTAMP", "JST"));
    // A nested field's is never read, so not checked.
    validateOptions(nested(columnOptionWithTimezone("t", "TIMESTAMP", "Asia/Tokyoo")));
  }

  // A string is not read as a TIMESTAMP or a DATETIME with a timestamp_format, as ruby reads it:
  // the configuration that asks for it is refused, rather than the value left as it is.
  @Test
  public void validateTimeOptions_refusesATimestampFormatAStringWouldBeReadWith() {
    for (String type : new String[] {"TIMESTAMP", "DATETIME"}) {
      refusesOption(
          "timestamp_format is not supported for a string converted to " + type,
          optionWithFormat("ts", type, "%Y/%m/%d %H:%M:%S"));
      refusesOption("not supported", optionWithFormat("ts", type, "java:yyyy/MM/dd HH:mm:ss"));
      refusesOption("not supported", optionWithFormat("ts", type, "ruby:%Y/%m/%d"));
      // Without one the value is given as it is.
      validateOptions(columnOption("ts", type, "NULLABLE", null, null));
    }
    // A DATE is read with no pattern, its timestamp_format never looked at, as in ruby; a STRING
    // on a string column never uses its pattern either.
    validateOptions(optionWithFormat("d", "DATE", "%Y/%m/%d"));
    validateOptions(optionWithFormat("s", "STRING", "%Z"));
  }

  // Only on a string column: a timestamp column's pattern is written with at most, and one of a
  // column the schema doesn't have is never used.
  @Test
  public void validateTimeOptions_aTimestampFormatIsRefusedOnAStringColumnOnly() {
    for (String type : new String[] {"TIMESTAMP", "DATETIME", "DATE", "STRING"}) {
      Map<String, Object> option = optionWithFormat("c", type, "%Y/%m/%d %H:%M:%S");
      validateIn(schema(Types.TIMESTAMP, "c"), option);
      validateIn(schema(Types.BOOLEAN, "c"), option);
      validateIn(schema(Types.STRING, "other"), option);
    }
  }

  // The same for a field nested in a RECORD, however deep, its type in any case as its converter
  // takes it. A nested DATE's is not looked at.
  @Test
  public void validateTimeOptions_refusesANestedTimestampFormat() {
    refusesOption("not supported", nested(optionWithFormat("t", "TIMESTAMP", "%Y/%m/%d")));
    refusesOption("not supported", nested(optionWithFormat("t", "datetime", "%Y/%m/%d")));
    refusesOption(
        "(column_options: r.in.t)",
        nested(record("in", "record", optionWithFormat("t", "TIMESTAMP", "%s"))));
    validateOptions(nested(optionWithFormat("d", "DATE", "%Y/%m/%d")));
    validateOptions(nested(columnOption("t", "TIMESTAMP", "NULLABLE", null, null)));
  }

  // A column option's type is taken exactly, as the visitors take it: `record` is no RECORD, so
  // its fields are never looked at; nor are the fields of an option that isn't a RECORD.
  @Test
  public void validateTimeOptions_typesAsTheConvertersTakeThem() {
    Map<String, Object> field = optionWithFormat("f", "TIMESTAMP", "%Y/%m/%d");
    validateOptions(record("s", "record", field));
    validateOptions(record("s", "STRING", field));
    validateOptions(optionWithFormat("ts", "timestamp", "%Y/%m/%d"));
  }

  // An option of a column the schema doesn't have is never looked at, as ruby makes no converter
  // for it.
  @Test
  public void validateTimeOptions_anOptionOfNoColumnOfTheSchemaIsNotChecked() {
    validateOptions(columnOptionWithTimezone("gone", "TIMESTAMP", "Asia/Tokyoo"));
    validateOptions(optionWithFormat("gone", "TIMESTAMP", "%Y/%m/%d"));
  }

  // The error names where the value was set: the column option, a nested field by its path, or
  // the default.
  @Test
  public void validateTimeOptions_namesWhereTheRefusedValueWasSet() {
    refuses("(default_timezone)", c -> c.set("default_timezone", "Asia/Tokyoo"));
    refusesOption("(column_options: s)", columnOptionWithTimezone("s", "STRING", "Asia/Tokyoo"));
    refusesOption("(column_options: ts)", optionWithFormat("ts", "TIMESTAMP", "%Y/%m/%d"));
    refusesOption("(column_options: r.t)", nested(optionWithFormat("t", "TIMESTAMP", "%Y/%m/%d")));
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
    Schema one = schema(Types.STRING, "s");
    BigqueryConfigValidator.validateTimeOptions(taskWith(c -> withOptions(c, first, second)), one);
    PluginTask reversed = taskWith(c -> withOptions(c, second, first));
    refuses("Asia/Tokyoo", () -> BigqueryConfigValidator.validateTimeOptions(reversed, one));
  }

  // A pattern that is written with is not checked here: one embulk can't build fails on the
  // first value.
  @Test
  public void validateTimeOptions_aPatternThatIsWrittenWithIsNotChecked() {
    validateTimeOptions(c -> c.set("default_timestamp_format", "java:yyyy-MM-dd VV bb"));
    validateIn(schema(Types.TIMESTAMP, "c"), optionWithFormat("c", "STRING", "java:bb"));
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
