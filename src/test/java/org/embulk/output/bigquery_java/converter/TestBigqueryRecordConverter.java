package org.embulk.output.bigquery_java.converter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.embulk.config.ConfigSource;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryFieldOption;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;
import org.embulk.util.config.ConfigMapper;
import org.embulk.util.config.ConfigMapperFactory;
import org.embulk.util.config.units.LocalFile;
import org.junit.Test;

public class TestBigqueryRecordConverter {
  private static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
      ConfigMapperFactory.builder().addDefaultModules().build();

  private static final ConfigMapper CONFIG_MAPPER = CONFIG_MAPPER_FACTORY.createConfigMapper();
  private static final ObjectMapper OBJECT_MAPPER = BigqueryUtil.getObjectMapper();
  private static final Instant STARTED_AT = Instant.parse("2020-05-01T00:00:00Z");
  private static final RubyCompatibleTimeParserFactory TIME_PARSER_FACTORY =
      new RubyCompatibleTimeParserFactory(STARTED_AT, "UTC", "%Y-%m-%d %H:%M:%S.%6N");

  // The parsers of a task whose default_timezone matters to the test.
  private static RubyCompatibleTimeParserFactory factoryOf(PluginTask task) {
    return new RubyCompatibleTimeParserFactory(
        STARTED_AT, task.getDefaultTimezone(), task.getDefaultTimestampFormat());
  }

  // BigqueryRecordConverter.convertRecordValue with the parsers of a UTC run.
  private static JsonNode convert(JsonNode data, List<BigqueryFieldOption> fields) {
    return BigqueryRecordConverter.convertRecordValue(data, fields, TIME_PARSER_FACTORY, 9);
  }

  private PluginTask createTask() {
    return createTask("UTC");
  }

  private PluginTask createTask(String defaultTimezone) {
    ConfigSource configSource = CONFIG_MAPPER_FACTORY.newConfigSource();
    configSource.set("mode", "replace");
    configSource.set("json_keyfile", LocalFile.ofContent(""));
    configSource.set("dataset", "test");
    configSource.set("table", "test");
    configSource.set("source_format", "NEWLINE_DELIMITED_JSON");
    configSource.set("default_timestamp_format", "%Y-%m-%d %H:%M:%S.%6N %:z");
    configSource.set("default_timezone", defaultTimezone);
    return CONFIG_MAPPER.map(configSource, PluginTask.class);
  }

  private BigqueryFieldOption createFieldOption(String name, String type) {
    ConfigSource configSource = CONFIG_MAPPER_FACTORY.newConfigSource();
    configSource.set("name", name);
    configSource.set("type", type);
    return CONFIG_MAPPER.map(configSource, BigqueryFieldOption.class);
  }

  private BigqueryFieldOption createFieldOption(String name, String type, String timestampFormat) {
    ConfigSource configSource = CONFIG_MAPPER_FACTORY.newConfigSource();
    configSource.set("name", name);
    configSource.set("type", type);
    configSource.set("timestamp_format", timestampFormat);
    return CONFIG_MAPPER.map(configSource, BigqueryFieldOption.class);
  }

  private BigqueryFieldOption createFieldOptionWithMode(String name, String type, String mode) {
    ConfigSource configSource = CONFIG_MAPPER_FACTORY.newConfigSource();
    configSource.set("name", name);
    configSource.set("type", type);
    configSource.set("mode", mode);
    return CONFIG_MAPPER.map(configSource, BigqueryFieldOption.class);
  }

  @Test
  public void testConvertStringField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("name", "test");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("name", "STRING"));

    JsonNode result = convert(data, fields);
    assertEquals("test", result.get("name").asText());
  }

  @Test
  public void testConvertBooleanField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("flag", "true");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("flag", "BOOLEAN"));

    JsonNode result = convert(data, fields);
    assertTrue(result.get("flag").isBoolean());
    assertEquals(true, result.get("flag").asBoolean());
  }

  @Test
  public void testConvertBooleanFieldNative() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("flag", true);

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("flag", "BOOLEAN"));

    JsonNode result = convert(data, fields);
    assertTrue(result.get("flag").isBoolean());
    assertEquals(true, result.get("flag").asBoolean());
  }

  @Test
  public void testConvertIntegerField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("count", "42");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("count", "INTEGER"));

    JsonNode result = convert(data, fields);
    assertEquals(42, result.get("count").asLong());
  }

  @Test
  public void testConvertIntegerFieldNative() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("count", 42);

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("count", "INTEGER"));

    JsonNode result = convert(data, fields);
    assertEquals(42, result.get("count").asLong());
  }

  @Test
  public void testConvertFloatField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("value", "3.14");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("value", "FLOAT"));

    JsonNode result = convert(data, fields);
    assertEquals(3.14, result.get("value").asDouble(), 0.001);
  }

  @Test
  public void testConvertBooleanField_takesTrueAndFalseExactly() throws Exception {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("flag", "BOOLEAN"));

    assertEquals("{\"flag\":true}", convert(json("{\"flag\":\"true\"}"), fields).toString());
    assertEquals("{\"flag\":false}", convert(json("{\"flag\":\"false\"}"), fields).toString());
    assertEquals("{\"flag\":false}", convert(json("{\"flag\":false}"), fields).toString());
    for (String value : new String[] {"\"TRUE\"", "\"False\"", "\" true\"", "\"1\"", "1", "{}"}) {
      JsonNode data = json("{\"flag\":" + value + "}");
      assertThrows(value, BigqueryTypeCastException.class, () -> convert(data, fields));
    }
  }

  // A nested field goes through the same reading as a string column, ruby's Integer() and
  // Float(), with the value as the JSON has it: a number, a string or something else.
  @Test
  public void testConvertIntegerField_readsAsRubyInteger() throws Exception {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("count", "INTEGER"));

    assertEquals("{\"count\":1000}", convert(json("{\"count\":\" 1_000 \"}"), fields).toString());
    assertEquals("{\"count\":26}", convert(json("{\"count\":\"0x1A\"}"), fields).toString());
    assertEquals(
        "{\"count\":12345678901234567890}",
        convert(json("{\"count\":\"12345678901234567890\"}"), fields).toString());
    assertEquals(
        "{\"count\":12345678901234567890}",
        convert(json("{\"count\":12345678901234567890}"), fields).toString());
    // A number with a fraction loses it, toward zero.
    assertEquals("{\"count\":1}", convert(json("{\"count\":1.9}"), fields).toString());
    assertEquals("{\"count\":-1}", convert(json("{\"count\":-1.9}"), fields).toString());
    assertEquals("{\"count\":1000}", convert(json("{\"count\":1e3}"), fields).toString());
    assertEquals("{\"count\":null}", convert(json("{\"count\":null}"), fields).toString());
  }

  @Test
  public void testConvertIntegerField_notAnInteger() throws Exception {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("count", "INTEGER"));

    for (String value : new String[] {"\"1.5\"", "\"\"", "\"abc\"", "true", "{}", "[1]"}) {
      JsonNode data = json("{\"count\":" + value + "}");
      assertThrows(value, BigqueryTypeCastException.class, () -> convert(data, fields));
    }
  }

  @Test
  public void testConvertFloatField_readsAsRubyFloat() throws Exception {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("value", "FLOAT"));

    assertEquals("{\"value\":1000.5}", convert(json("{\"value\":\"1_000.5\"}"), fields).toString());
    assertEquals("{\"value\":1000.0}", convert(json("{\"value\":\"1e3\"}"), fields).toString());
    assertEquals("{\"value\":3.14}", convert(json("{\"value\":3.14}"), fields).toString());
    // An integer becomes a Float.
    assertEquals("{\"value\":5.0}", convert(json("{\"value\":5}"), fields).toString());
    assertEquals("{\"value\":null}", convert(json("{\"value\":null}"), fields).toString());
  }

  @Test
  public void testConvertFloatField_notAFloat() throws Exception {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("value", "FLOAT"));

    for (String value :
        new String[] {"\"1.\"", "\"\"", "\"NaN\"", "\"1e400\"", "1e400", "-1e400", "false", "{}"}) {
      JsonNode data = json("{\"value\":" + value + "}");
      assertThrows(value, BigqueryTypeCastException.class, () -> convert(data, fields));
    }
  }

  private static JsonNode json(String text) throws Exception {
    return OBJECT_MAPPER.readTree(text);
  }

  @Test
  public void testConvertTimestampField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("created_at", "2020/05/01 12:00:00");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("created_at", "TIMESTAMP", "%Y/%m/%d %H:%M:%S"));

    JsonNode result = convert(data, fields);
    assertEquals("2020-05-01 12:00:00.000000 +00:00", result.get("created_at").asText());
  }

  @Test
  public void testConvertDatetimeField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("updated_at", "2020/05/01 12:00:00");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("updated_at", "DATETIME", "%Y/%m/%d %H:%M:%S"));

    JsonNode result = convert(data, fields);
    assertEquals("2020-05-01 12:00:00.000000", result.get("updated_at").asText());
  }

  @Test
  public void testConvertDateField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("birth_date", "2020/05/01");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("birth_date", "DATE", "%Y/%m/%d"));

    JsonNode result = convert(data, fields);
    assertEquals("2020-05-01", result.get("birth_date").asText());
  }

  @Test
  public void testConvertRepeatedMode() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    ArrayNode array = OBJECT_MAPPER.createArrayNode();
    array.add("true");
    array.add("false");
    data.set("flags", array);

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOptionWithMode("flags", "BOOLEAN", "REPEATED"));

    JsonNode result = convert(data, fields);
    assertTrue(result.get("flags").isArray());
    assertEquals(true, result.get("flags").get(0).asBoolean());
    assertEquals(false, result.get("flags").get(1).asBoolean());
  }

  @Test
  public void testConvertNestedRecord() throws Exception {
    ObjectNode inner = OBJECT_MAPPER.createObjectNode();
    inner.put("city", "Tokyo");
    inner.put("zip", "100");

    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.set("address", inner);

    ConfigSource addressFieldConfig = CONFIG_MAPPER_FACTORY.newConfigSource();
    addressFieldConfig.set("name", "address");
    addressFieldConfig.set("type", "RECORD");
    List<ConfigSource> subFields = new ArrayList<>();
    ConfigSource cityField = CONFIG_MAPPER_FACTORY.newConfigSource();
    cityField.set("name", "city");
    cityField.set("type", "STRING");
    subFields.add(cityField);
    ConfigSource zipField = CONFIG_MAPPER_FACTORY.newConfigSource();
    zipField.set("name", "zip");
    zipField.set("type", "INTEGER");
    subFields.add(zipField);
    addressFieldConfig.set("fields", subFields);

    BigqueryFieldOption addressOption =
        CONFIG_MAPPER.map(addressFieldConfig, BigqueryFieldOption.class);

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(addressOption);

    JsonNode result = convert(data, fields);
    assertEquals("Tokyo", result.get("address").get("city").asText());
    assertEquals(100, result.get("address").get("zip").asLong());
  }

  @Test
  public void testConvertJsonField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    ObjectNode jsonValue = OBJECT_MAPPER.createObjectNode();
    jsonValue.put("key", "value");
    jsonValue.put("num", 123);
    data.set("metadata", jsonValue);

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("metadata", "JSON"));

    JsonNode result = convert(data, fields);
    assertEquals("value", result.get("metadata").get("key").asText());
    assertEquals(123, result.get("metadata").get("num").asInt());
  }

  // A nested NUMERIC goes through the same reading as a string column's, with the value as the
  // JSON has it, and is rounded up to the RECORD column's scale.
  @Test
  public void testConvertNumericField_readsAsRubyBigDecimal() throws Exception {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("price", "NUMERIC"));

    assertEquals(
        "{\"price\":1000.5}", convert(json("{\"price\":\" 1_000.5 \"}"), fields).toString());
    assertEquals("{\"price\":99.99}", convert(json("{\"price\":99.99}"), fields).toString());
    assertEquals("{\"price\":5}", convert(json("{\"price\":5}"), fields).toString());
    assertEquals(
        "{\"price\":0.12345679}", convert(json("{\"price\":0.1234567891}"), fields).toString());
    assertEquals("{\"price\":null}", convert(json("{\"price\":null}"), fields).toString());
    // The number a text begins with, and 0 for one that begins with none or for anything else.
    assertEquals("{\"price\":1}", convert(json("{\"price\":\"1,000\"}"), fields).toString());
    for (String value : new String[] {"\"abc\"", "true", "{}", "[1]"}) {
      JsonNode result = convert(json("{\"price\":" + value + "}"), fields);
      assertEquals(value, 0, result.get("price").decimalValue().signum());
    }
    // As ruby writes them, for BigQuery to refuse.
    assertEquals("{\"price\":\"NaN\"}", convert(json("{\"price\":\"NaN\"}"), fields).toString());
    assertEquals("{\"price\":\"Infinity\"}", convert(json("{\"price\":1e400}"), fields).toString());
  }

  @Test
  public void testConvertNumericField_roundsToTheColumnScaleAtAnyDepth() throws Exception {
    ConfigSource inner = CONFIG_MAPPER_FACTORY.newConfigSource();
    inner.set("name", "price");
    inner.set("type", "NUMERIC");
    ConfigSource outer = CONFIG_MAPPER_FACTORY.newConfigSource();
    outer.set("name", "item");
    outer.set("type", "RECORD");
    outer.set("fields", Arrays.asList(inner));
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("price", "NUMERIC"));
    fields.add(CONFIG_MAPPER.map(outer, BigqueryFieldOption.class));

    JsonNode result =
        BigqueryRecordConverter.convertRecordValue(
            json("{\"price\":\"1.551\",\"item\":{\"price\":-1.559}}"),
            fields,
            TIME_PARSER_FACTORY,
            2);

    assertEquals("{\"price\":1.56,\"item\":{\"price\":-1.55}}", result.toString());
  }

  @Test
  public void testConvertNumericField() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("price", 99.99);

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("price", "NUMERIC"));

    JsonNode result = convert(data, fields);
    assertEquals(99.99, result.get("price").asDouble(), 0.001);
  }

  @Test
  public void testNullInput() {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("name", "STRING"));

    JsonNode result = convert(null, fields);
    assertNull(result);
  }

  @Test
  public void testNullNodeInput() {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("name", "STRING"));

    JsonNode nullNode = OBJECT_MAPPER.getNodeFactory().nullNode();
    JsonNode result = convert(nullNode, fields);
    assertTrue(result.isNull());
  }

  @Test
  public void testMissingFieldInData() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("other", "value");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("name", "STRING"));

    JsonNode result = convert(data, fields);
    assertEquals("value", result.get("other").asText());
    assertNull(result.get("name"));
  }

  @Test
  public void testNullFieldValue() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.putNull("name");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("name", "BOOLEAN"));

    JsonNode result = convert(data, fields);
    assertTrue(result.get("name").isNull());
  }

  @Test
  public void testArrayInput() throws Exception {
    ObjectNode elem1 = OBJECT_MAPPER.createObjectNode();
    elem1.put("count", "1");
    ObjectNode elem2 = OBJECT_MAPPER.createObjectNode();
    elem2.put("count", "2");

    ArrayNode array = OBJECT_MAPPER.createArrayNode();
    array.add(elem1);
    array.add(elem2);

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("count", "INTEGER"));

    JsonNode result = convert(array, fields);
    assertTrue(result.isArray());
    assertEquals(1, result.get(0).get("count").asLong());
    assertEquals(2, result.get(1).get("count").asLong());
  }

  @Test
  public void testConvertTimestampField_usesDefaultTimezone() throws Exception {
    PluginTask task = createTask("Asia/Tokyo");

    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("created_at", "2020/05/01 12:00:00");

    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOption("created_at", "TIMESTAMP", "%Y/%m/%d %H:%M:%S"));

    JsonNode result = BigqueryRecordConverter.convertRecordValue(data, fields, factoryOf(task), 9);
    assertEquals("2020-05-01 12:00:00.000000 +09:00", result.get("created_at").asText());
  }

  // A nested field is read as ruby reads a string column (the same string_converter): the wall
  // clock of an input with its own offset is kept and the offset swapped for the timezone.
  @Test
  public void testConvertTimestampField_keepsTheWallClockOfAnInputWithAnOffset() throws Exception {
    PluginTask task = createTask("Asia/Tokyo");

    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("created_at", "2020/05/01 23:00:00 +0000");
    data.put("updated_at", "2020/05/01 23:00:00 +0000");
    data.put("birth_date", "2020/05/01 23:00:00 +0000");

    String format = "%Y/%m/%d %H:%M:%S %z";
    List<BigqueryFieldOption> fields =
        Arrays.asList(
            createFieldOption("created_at", "TIMESTAMP", format),
            createFieldOption("updated_at", "DATETIME", format),
            createFieldOption("birth_date", "DATE", format));

    JsonNode result = BigqueryRecordConverter.convertRecordValue(data, fields, factoryOf(task), 9);
    assertEquals("2020-05-01 23:00:00.000000 +09:00", result.get("created_at").asText());
    assertEquals("2020-05-01 23:00:00.000000", result.get("updated_at").asText());
    assertEquals("2020-05-01", result.get("birth_date").asText());
  }

  // Through the record: ruby's RECORD converter raises for the whole record when a field's
  // converter does, and so does convertRecordValue(), instead of keeping the value for BigQuery
  // to reject at load time.
  @Test
  public void testConvertRecordValue_rejectsANestedTimeValueThePatternDoesNotRead()
      throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("created_at", "not a time");

    List<BigqueryFieldOption> fields =
        Arrays.asList(createFieldOption("created_at", "TIMESTAMP", "%Y/%m/%d %H:%M:%S"));

    assertThrows(BigqueryTypeCastException.class, () -> convert(data, fields));
  }

  // As ruby, a DATE is read with Time.parse whether or not timestamp_format is set.
  @Test
  public void testConvertDateField_readsTheDateWithoutTimestampFormat() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("birth_date", "2020/05/01");
    data.put("other_date", "01/05/2020");

    List<BigqueryFieldOption> fields =
        Arrays.asList(
            createFieldOption("birth_date", "DATE"),
            createFieldOption("other_date", "DATE", "%Y-%m-%d"));

    JsonNode result = convert(data, fields);
    assertEquals("2020-05-01", result.get("birth_date").asText());
    assertEquals("2020-05-01", result.get("other_date").asText());
  }

  // Ruby's Time.parse and Time.strptime take a String only, so a number, a boolean or an object
  // in a nested time field is a type-cast error there, not read as its text.
  @Test
  public void testConvertTimeField_rejectsANodeThatIsNotText() throws Exception {
    List<BigqueryFieldOption> fields = Arrays.asList(createFieldOption("d", "DATE"));

    ObjectNode number = OBJECT_MAPPER.createObjectNode();
    number.put("d", 20200501);
    BigqueryTypeCastException e =
        assertThrows(BigqueryTypeCastException.class, () -> convert(number, fields));
    assertEquals("20200501 cannot be converted to DATE", e.getMessage());

    ObjectNode object = OBJECT_MAPPER.createObjectNode();
    object.set("d", OBJECT_MAPPER.createObjectNode().put("x", 1));
    e = assertThrows(BigqueryTypeCastException.class, () -> convert(object, fields));
    assertEquals("{\"x\":1} cannot be converted to DATE", e.getMessage());

    ObjectNode bool = OBJECT_MAPPER.createObjectNode();
    bool.put("d", true);
    assertThrows(BigqueryTypeCastException.class, () -> convert(bool, fields));

    ObjectNode text = OBJECT_MAPPER.createObjectNode();
    text.put("d", "20200501");
    assertEquals("2020-05-01", convert(text, fields).get("d").asText());
  }

  // Only where the value is read: a TIMESTAMP or DATETIME with no timestamp_format is left as it
  // is, a number included (ruby: `val`), and read with one.
  @Test
  public void testConvertTimeField_leavesANumberAsItIsWhenNothingReadsIt() throws Exception {
    ObjectNode data = OBJECT_MAPPER.createObjectNode();
    data.put("ts", 1588374000);
    data.put("dt", 1588374000);

    List<BigqueryFieldOption> asIs =
        Arrays.asList(createFieldOption("ts", "TIMESTAMP"), createFieldOption("dt", "DATETIME"));
    JsonNode result = convert(data, asIs);
    assertEquals(1588374000, result.get("ts").asLong());
    assertEquals(1588374000, result.get("dt").asLong());

    List<BigqueryFieldOption> read = Arrays.asList(createFieldOption("ts", "TIMESTAMP", "%s"));
    assertThrows(BigqueryTypeCastException.class, () -> convert(data, read));
  }

  private JsonNode convertRepeated(String type, String json) throws Exception {
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(createFieldOptionWithMode("v", type, "REPEATED"));
    return convert(OBJECT_MAPPER.readTree(json), fields);
  }

  // ruby maps over the value of a REPEATED field, and a value with no `map` is a type-cast error.
  @Test
  public void testConvertRepeatedMode_refusesAValueThatIsNotAnArray() {
    for (String type : new String[] {"STRING", "INTEGER", "FLOAT", "BOOLEAN", "RECORD", "JSON"}) {
      for (String json : new String[] {"{\"v\":\"a\"}", "{\"v\":5}", "{\"v\":true}"}) {
        BigqueryTypeCastException e =
            assertThrows(
                type + " " + json,
                BigqueryTypeCastException.class,
                () -> convertRepeated(type, json));
        assertTrue(e.getMessage(), e.getMessage().contains("cannot be converted to a REPEATED"));
      }
    }
  }

  @Test
  public void testConvertRepeatedMode_leavesANullAndConvertsEachElement() throws Exception {
    assertEquals("{\"v\":null}", convertRepeated("INTEGER", "{\"v\":null}").toString());
    assertEquals("{\"v\":[]}", convertRepeated("INTEGER", "{\"v\":[]}").toString());
    assertEquals(
        "{\"v\":[1,null,2]}", convertRepeated("INTEGER", "{\"v\":[\"1\",null,2]}").toString());
  }

  // An object has a `map` in ruby, over its [key, value] pairs: {} is [], and each pair of
  // another is converted as an element.
  @Test
  public void testConvertRepeatedMode_mapsAnObjectAsItsPairs() throws Exception {
    for (String type : new String[] {"STRING", "INTEGER", "FLOAT", "BOOLEAN", "RECORD", "JSON"}) {
      assertEquals(type, "{\"v\":[]}", convertRepeated(type, "{\"v\":{}}").toString());
    }
    assertEquals(
        "{\"v\":[[\"a\",1],[\"b\",2]]}",
        convertRepeated("STRING", "{\"v\":{\"a\":1,\"b\":2}}").toString());
    assertEquals("{\"v\":[[\"a\",1]]}", convertRepeated("RECORD", "{\"v\":{\"a\":1}}").toString());
    assertThrows(
        BigqueryTypeCastException.class, () -> convertRepeated("INTEGER", "{\"v\":{\"a\":1}}"));
    assertThrows(
        BigqueryTypeCastException.class, () -> convertRepeated("BOOLEAN", "{\"v\":{\"a\":1}}"));
  }

  @Test
  public void testConvertRepeatedRecordWithFields() throws Exception {
    ConfigSource inner = CONFIG_MAPPER_FACTORY.newConfigSource().set("name", "n");
    ConfigSource outer =
        CONFIG_MAPPER_FACTORY
            .newConfigSource()
            .set("name", "v")
            .set("type", "RECORD")
            .set("mode", "REPEATED")
            .set("fields", java.util.Arrays.asList(inner.set("type", "INTEGER")));
    List<BigqueryFieldOption> fields = new ArrayList<>();
    fields.add(CONFIG_MAPPER.map(outer, BigqueryFieldOption.class));

    assertEquals(
        "{\"v\":[{\"n\":1},{\"n\":2}]}",
        convert(OBJECT_MAPPER.readTree("{\"v\":[{\"n\":\"1\"},{\"n\":2}]}"), fields).toString());
    assertEquals("{\"v\":[]}", convert(OBJECT_MAPPER.readTree("{\"v\":{}}"), fields).toString());
    assertThrows(
        BigqueryTypeCastException.class,
        () -> convert(OBJECT_MAPPER.readTree("{\"v\":5}"), fields));
  }
}
