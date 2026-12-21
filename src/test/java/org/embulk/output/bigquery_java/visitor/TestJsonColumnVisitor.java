package org.embulk.output.bigquery_java.visitor;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Function;
import org.embulk.config.ConfigSource;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;
import org.embulk.spi.Column;
import org.embulk.spi.PageReader;
import org.embulk.spi.Schema;
import org.embulk.spi.type.Types;
import org.embulk.util.config.ConfigMapper;
import org.embulk.util.config.ConfigMapperFactory;
import org.embulk.util.config.units.LocalFile;
import org.junit.Test;
import org.msgpack.value.Value;
import org.msgpack.value.impl.ImmutableArrayValueImpl;
import org.msgpack.value.impl.ImmutableDoubleValueImpl;
import org.msgpack.value.impl.ImmutableLongValueImpl;
import org.msgpack.value.impl.ImmutableMapValueImpl;
import org.msgpack.value.impl.ImmutableStringValueImpl;

public class TestJsonColumnVisitor {
  protected static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
      ConfigMapperFactory.builder().addDefaultModules().build();

  protected static final ConfigMapper CONFIG_MAPPER = CONFIG_MAPPER_FACTORY.createConfigMapper();

  @Test
  public void testBooleanColumn() throws IOException {
    assertEquals(true, visitColumn(true, JsonColumnVisitor::booleanColumn));
    assertEquals(false, visitColumn(false, JsonColumnVisitor::booleanColumn));
    assertNull(visitColumn(null, JsonColumnVisitor::booleanColumn));

    assertEquals(
        "true", visitColumn(true, JsonColumnVisitor::booleanColumn, x -> x.set("type", "STRING")));
  }

  @Test
  public void testLongColumn() throws IOException {
    assertEquals(100, visitColumn(100L, JsonColumnVisitor::longColumn));
    assertNull(visitColumn(null, JsonColumnVisitor::longColumn));

    assertEquals(
        "100", visitColumn(100L, JsonColumnVisitor::longColumn, x -> x.set("type", "STRING")));
  }

  @Test
  public void testDoubleColumn() throws IOException {
    assertEquals(100.5, visitColumn(100.5, JsonColumnVisitor::doubleColumn));
    assertNull(visitColumn(null, JsonColumnVisitor::doubleColumn));

    assertEquals(
        "100.5", visitColumn(100.5, JsonColumnVisitor::doubleColumn, x -> x.set("type", "STRING")));
  }

  @Test
  public void testStringColumn() throws IOException {
    assertEquals("test", visitColumn("test", JsonColumnVisitor::stringColumn));
    assertEquals("あ", visitColumn("あ", JsonColumnVisitor::stringColumn));
    assertEquals("😄", visitColumn("😄", JsonColumnVisitor::stringColumn));
    assertNull(visitColumn(null, JsonColumnVisitor::stringColumn));

    assertEquals(
        100, visitColumn("100", JsonColumnVisitor::stringColumn, x -> x.set("type", "INTEGER")));
  }

  @SuppressWarnings("deprecation")
  @Test
  public void testTimestampColumn() throws IOException {
    assertEquals(
        "1970-01-01 00:00:00.000000 +00:00",
        visitColumn(
            org.embulk.spi.time.Timestamp.ofEpochMilli(0), JsonColumnVisitor::timestampColumn));
    assertNull(visitColumn(null, JsonColumnVisitor::timestampColumn));

    assertEquals(
        10,
        visitColumn(
            org.embulk.spi.time.Timestamp.ofEpochMilli(10000),
            JsonColumnVisitor::timestampColumn,
            x -> x.set("type", "INTEGER")));
  }

  @Test
  public void testJsonColumn() throws IOException {
    ImmutableMapValueImpl jsonObject =
        new ImmutableMapValueImpl(
            new Value[] {
              new ImmutableStringValueImpl("k0"),
              new ImmutableDoubleValueImpl(2.5),
              new ImmutableStringValueImpl("k1"),
              new ImmutableArrayValueImpl(
                  new Value[] {new ImmutableLongValueImpl(0), new ImmutableLongValueImpl(1)}),
              new ImmutableStringValueImpl("k2"),
              new ImmutableMapValueImpl(
                  new Value[] {
                    new ImmutableStringValueImpl("😀"), new ImmutableStringValueImpl("😀")
                  })
            });
    assertEquals(
        "{\"k0\":2.5,\"k1\":[0,1],\"k2\":{\"\\uD83D\\uDE00\":\"\\uD83D\\uDE00\"}}",
        visitColumn(jsonObject, JsonColumnVisitor::jsonColumn));
    assertNull(visitColumn(null, JsonColumnVisitor::jsonColumn));

    // columnOption is ignored for types other than RECORD/JSON
    assertEquals(
        "{\"k0\":2.5,\"k1\":[0,1],\"k2\":{\"\\uD83D\\uDE00\":\"\\uD83D\\uDE00\"}}",
        visitColumn(jsonObject, JsonColumnVisitor::jsonColumn, x -> x.set("type", "INTEGER")));
  }

  @Test
  public void testJsonColumnWithJsonTypeDoesNotDoubleEncode() throws IOException {
    ImmutableMapValueImpl jsonObject =
        new ImmutableMapValueImpl(
            new Value[] {
              new ImmutableStringValueImpl("msg"), new ImmutableStringValueImpl("hello")
            });

    // type: JSON must pass the value through as-is (matching ruby's json_converter for type:
    // JSON), not re-encode it into a JSON string as the default (type: STRING) path does.
    assertEquals(
        Collections.singletonMap("msg", "hello"),
        visitColumn(jsonObject, JsonColumnVisitor::jsonColumn, x -> x.set("type", "JSON")));
    assertNull(visitColumn(null, JsonColumnVisitor::jsonColumn, x -> x.set("type", "JSON")));
  }

  // A nested field's value that can't be read fails the record as the type-cast error it is, as
  // ruby's json_converter lets a field converter's TypeCastError through.
  @Test
  public void testJsonColumnRecordTellsANestedValueThatCannotBeReadAsATypeCastError() {
    Value[] keyAndValue = {
      new ImmutableStringValueImpl("d"), new ImmutableStringValueImpl("not a date")
    };
    ImmutableMapValueImpl record = new ImmutableMapValueImpl(keyAndValue);
    Function<ConfigSource, ConfigSource> recordOfADate =
        x -> x.set("type", "RECORD").set("fields", Arrays.asList(field("d", "DATE")));
    BigqueryTypeCastException e =
        assertThrows(
            BigqueryTypeCastException.class,
            () -> visitColumn(record, JsonColumnVisitor::jsonColumn, recordOfADate));
    assertTrue(e.getMessage(), e.getMessage().startsWith("not a date cannot be converted to DATE"));
  }

  // A NUMERIC nested in a RECORD is rounded to the scale of the column.
  @Test
  public void testJsonColumnRecordRoundsANestedNumericToTheColumnScale() throws IOException {
    Value[] keyAndValue = {
      new ImmutableStringValueImpl("n"), new ImmutableStringValueImpl("1.231")
    };
    ImmutableMapValueImpl record = new ImmutableMapValueImpl(keyAndValue);
    Function<ConfigSource, ConfigSource> recordOfANumeric =
        x ->
            x.set("type", "RECORD")
                .set("scale", 2)
                .set("fields", Arrays.asList(field("n", "NUMERIC")));
    assertEquals(
        Collections.singletonMap("n", 1.24),
        visitColumn(record, JsonColumnVisitor::jsonColumn, recordOfANumeric));
  }

  private static ConfigSource field(String name, String type) {
    return CONFIG_MAPPER_FACTORY.newConfigSource().set("name", name).set("type", type);
  }

  private Object visitColumn(Object value, BiConsumer<JsonColumnVisitor, Column> visit)
      throws IOException {
    return visitColumn(value, visit, null);
  }

  @SuppressWarnings("unchecked")
  private Object visitColumn(
      Object value,
      BiConsumer<JsonColumnVisitor, Column> visit,
      Function<ConfigSource, ConfigSource> columnOption)
      throws IOException {
    ConfigSource configSource = CONFIG_MAPPER_FACTORY.newConfigSource();
    configSource.set("mode", "replace");
    configSource.set("json_keyfile", LocalFile.ofContent(""));
    configSource.set("dataset", "test");
    configSource.set("table", "test");
    configSource.set("source_format", "NEWLINE_DELIMITED_JSON");
    PluginTask task = CONFIG_MAPPER.map(configSource, PluginTask.class);
    Column column = new Column(0, "k", Types.STRING);
    try (PageReader pageReader = new PageReaderForTest(value)) {
      List<BigqueryColumnOption> columnOptions = new ArrayList<>();
      if (columnOption != null) {
        ConfigSource c = CONFIG_MAPPER_FACTORY.newConfigSource().set("name", "k");
        BigqueryColumnOption bigqueryColumnOption =
            CONFIG_MAPPER.map(columnOption.apply(c), BigqueryColumnOption.class);
        columnOptions.add(bigqueryColumnOption);
      }
      RubyCompatibleTimeParserFactory factory =
          new RubyCompatibleTimeParserFactory(
              Instant.now(), task.getDefaultTimezone(), task.getDefaultTimestampFormat());
      JsonColumnVisitor jsonColumnVisitor =
          new JsonColumnVisitor(pageReader, columnOptions, factory);
      visit.accept(jsonColumnVisitor, column);

      String json = new String(jsonColumnVisitor.getByteArray(), StandardCharsets.UTF_8);
      ObjectMapper mapper = new ObjectMapper();
      Map<String, Object> map = mapper.readValue(json, Map.class);
      return map.get("k");
    }
  }

  @SuppressWarnings("deprecation")
  private static class PageReaderForTest extends PageReader {
    private final Object value;

    public PageReaderForTest(Object value) {
      super(new Schema(new ArrayList<>()));
      this.value = value;
    }

    @Override
    public boolean isNull(Column column) {
      return value == null;
    }

    @Override
    public boolean getBoolean(Column column) {
      return (boolean) value;
    }

    @Override
    public long getLong(Column column) {
      return (long) value;
    }

    @Override
    public double getDouble(Column column) {
      return (double) value;
    }

    @Override
    public String getString(Column column) {
      return (String) value;
    }

    @Override
    public org.embulk.spi.time.Timestamp getTimestamp(Column column) {
      return (org.embulk.spi.time.Timestamp) value;
    }

    @Override
    public Value getJson(Column column) {
      return (Value) value;
    }
  }

  // ruby fails to write a NaN or an infinity (JSON::GeneratorError) that no field makes a string
  // of; Value#toJson() alone would write a null.
  @Test
  public void testJsonColumnRefusesANumberThatIsNoJson() {
    List<Function<ConfigSource, ConfigSource>> options =
        Arrays.asList(
            null,
            x -> x.set("type", "JSON"),
            x -> x.set("type", "RECORD"),
            x -> x.set("type", "RECORD").set("fields", Arrays.asList(field("v", "STRING"))));
    for (double number :
        new double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
      Value[] nested = {new ImmutableStringValueImpl("x"), new ImmutableDoubleValueImpl(number)};
      Value[][] records = {
        {new ImmutableStringValueImpl("v"), new ImmutableDoubleValueImpl(number)},
        {
          new ImmutableStringValueImpl("w"),
          new ImmutableArrayValueImpl(new Value[] {new ImmutableMapValueImpl(nested)})
        }
      };
      for (Value[] keyAndValue : records) {
        for (Function<ConfigSource, ConfigSource> option : options) {
          BigqueryTypeCastException e =
              assertThrows(
                  BigqueryTypeCastException.class,
                  () ->
                      visitColumn(
                          new ImmutableMapValueImpl(keyAndValue),
                          JsonColumnVisitor::jsonColumn,
                          option));
          assertEquals(number + " is not allowed in JSON", e.getMessage());
        }
      }
    }
  }

  // A REPEATED field of a json column's RECORD is mapped as ruby maps it.
  @Test
  public void testJsonColumnRecordMapsARepeatedField() throws IOException {
    Function<ConfigSource, ConfigSource> recordOfRepeatedIntegers =
        x ->
            x.set("type", "RECORD")
                .set("fields", Arrays.asList(field("v", "INTEGER").set("mode", "REPEATED")));
    Value key = new ImmutableStringValueImpl("v");
    Value[] ofAnArray = {
      key, new ImmutableArrayValueImpl(new Value[] {new ImmutableStringValueImpl("1")})
    };
    assertEquals(
        Collections.singletonMap("v", Arrays.asList(1)),
        visitColumn(
            new ImmutableMapValueImpl(ofAnArray),
            JsonColumnVisitor::jsonColumn,
            recordOfRepeatedIntegers));

    Value[] ofAnEmptyObject = {key, new ImmutableMapValueImpl(new Value[0])};
    assertEquals(
        Collections.singletonMap("v", Collections.emptyList()),
        visitColumn(
            new ImmutableMapValueImpl(ofAnEmptyObject),
            JsonColumnVisitor::jsonColumn,
            recordOfRepeatedIntegers));

    Value[] ofAScalar = {key, new ImmutableLongValueImpl(1)};
    assertThrows(
        BigqueryTypeCastException.class,
        () ->
            visitColumn(
                new ImmutableMapValueImpl(ofAScalar),
                JsonColumnVisitor::jsonColumn,
                recordOfRepeatedIntegers));
  }

  // A NUMERIC field makes a string of a NaN or an infinity, as ruby does, for BigQuery to refuse.
  @Test
  public void testJsonColumnRecordWritesWhatANumericFieldMakesOfANumberThatIsNoJson()
      throws IOException {
    Function<ConfigSource, ConfigSource> recordOfANumeric =
        x -> x.set("type", "RECORD").set("fields", Arrays.asList(field("n", "NUMERIC")));
    double[] numbers = {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY};
    String[] written = {"NaN", "Infinity", "-Infinity"};
    for (int i = 0; i < numbers.length; i++) {
      Value[] keyAndValue = {
        new ImmutableStringValueImpl("n"),
        new ImmutableDoubleValueImpl(numbers[i]),
        new ImmutableStringValueImpl("other"),
        new ImmutableArrayValueImpl(new Value[] {new ImmutableLongValueImpl(1)})
      };
      Map<String, Object> expected = new HashMap<>();
      expected.put("n", written[i]);
      expected.put("other", Arrays.asList(1));
      assertEquals(
          expected,
          visitColumn(
              new ImmutableMapValueImpl(keyAndValue),
              JsonColumnVisitor::jsonColumn,
              recordOfANumeric));
    }
  }

  // A RECORD with no fields is the value itself, as ruby's json_converter returns it.
  @Test
  public void testJsonColumnRecordWithNoFieldsIsNotEncodedTwice() throws IOException {
    Value[] keyAndValue = {new ImmutableStringValueImpl("a"), new ImmutableLongValueImpl(1)};
    assertEquals(
        Collections.singletonMap("a", 1),
        visitColumn(
            new ImmutableMapValueImpl(keyAndValue),
            JsonColumnVisitor::jsonColumn,
            x -> x.set("type", "RECORD")));
  }

  // {"a":{"a": ... {}}}, `depth` objects in all.
  private static Value objects(int depth) {
    Value value = new ImmutableMapValueImpl(new Value[0]);
    for (int i = 1; i < depth; i++) {
      value = new ImmutableMapValueImpl(new Value[] {new ImmutableStringValueImpl("a"), value});
    }
    return value;
  }

  // ruby writes a row nested 100 deep at most, the row itself being the first; a json column
  // written as a STRING is its own JSON, with no row around it.
  @Test
  public void testJsonColumnRefusesAValueNestedTooDeep() throws IOException {
    List<Function<ConfigSource, ConfigSource>> asAValue =
        Arrays.asList(
            x -> x.set("type", "JSON"),
            x -> x.set("type", "RECORD"),
            x -> x.set("type", "RECORD").set("fields", Arrays.asList(field("v", "STRING"))));
    for (Function<ConfigSource, ConfigSource> option : asAValue) {
      visitColumn(objects(99), JsonColumnVisitor::jsonColumn, option);
      assertThrows(
          BigqueryTypeCastException.class,
          () -> visitColumn(objects(100), JsonColumnVisitor::jsonColumn, option));
    }

    visitColumn(objects(100), JsonColumnVisitor::jsonColumn);
    assertThrows(
        BigqueryTypeCastException.class,
        () -> visitColumn(objects(101), JsonColumnVisitor::jsonColumn));

    // A NUMERIC field makes 0 of an object, so what is written is not deep.
    assertEquals(
        Collections.singletonMap("a", 0),
        visitColumn(
            objects(150),
            JsonColumnVisitor::jsonColumn,
            x -> x.set("type", "RECORD").set("fields", Arrays.asList(field("a", "NUMERIC")))));
  }
}
