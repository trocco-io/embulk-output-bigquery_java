package org.embulk.output.bigquery_java.visitor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.BigqueryValueConverter;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.converter.BigqueryRecordConverter;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;
import org.embulk.spi.Column;
import org.embulk.spi.PageReader;
import org.msgpack.value.Value;
import org.msgpack.value.ValueFactory;

public class JsonColumnVisitor implements BigqueryColumnVisitor {
  final PageReader reader;
  private final ObjectNode node;
  private List<BigqueryColumnOption> columnOptions;
  // The run's time parsers, one per timestamp_format and timezone, see BigqueryPageOutput.
  private final RubyCompatibleTimeParserFactory timeParserFactory;

  public JsonColumnVisitor(
      PageReader reader,
      List<BigqueryColumnOption> columnOptions,
      RubyCompatibleTimeParserFactory timeParserFactory) {
    this.reader = reader;
    this.columnOptions = columnOptions;
    this.timeParserFactory = timeParserFactory;
    this.node = BigqueryUtil.getObjectMapper().createObjectNode();
  }

  public byte[] getByteArray() {
    String json = node.toString() + "\n";
    return json.getBytes(StandardCharsets.UTF_8);
  }

  @Override
  public void booleanColumn(Column column) {
    if (reader.isNull(column)) {
      node.putNull(column.getName());
    } else {
      Optional<BigqueryColumnOption> columnOption =
          BigqueryUtil.findColumnOption(column.getName(), this.columnOptions);
      BigqueryColumnOptionType bigqueryColumnOptionType;
      if (columnOption.isPresent() && columnOption.get().getType().isPresent()) {
        bigqueryColumnOptionType =
            BigqueryColumnOptionType.valueOf(columnOption.get().getType().get());
      } else {
        bigqueryColumnOptionType = BigqueryColumnOptionType.BOOLEAN;
      }
      BigqueryValueConverter.convertAndSet(
          this.node, column.getName(), reader.getBoolean(column), bigqueryColumnOptionType);
    }
  }

  @Override
  public void longColumn(Column column) {
    if (reader.isNull(column)) {
      node.putNull(column.getName());
    } else {
      Optional<BigqueryColumnOption> columnOption =
          BigqueryUtil.findColumnOption(column.getName(), this.columnOptions);
      BigqueryColumnOptionType bigqueryColumnOptionType;
      if (columnOption.isPresent() && columnOption.get().getType().isPresent()) {
        bigqueryColumnOptionType =
            BigqueryColumnOptionType.valueOf(columnOption.get().getType().get());
      } else {
        bigqueryColumnOptionType = BigqueryColumnOptionType.INTEGER;
      }
      BigqueryValueConverter.convertAndSet(
          this.node, column.getName(), reader.getLong(column), bigqueryColumnOptionType);
    }
  }

  @Override
  public void doubleColumn(Column column) {
    if (reader.isNull(column)) {
      node.putNull(column.getName());
    } else {
      Optional<BigqueryColumnOption> columnOption =
          BigqueryUtil.findColumnOption(column.getName(), this.columnOptions);
      BigqueryColumnOptionType bigqueryColumnOptionType;
      if (columnOption.isPresent() && columnOption.get().getType().isPresent()) {
        bigqueryColumnOptionType =
            BigqueryColumnOptionType.valueOf(columnOption.get().getType().get());
      } else {
        bigqueryColumnOptionType = BigqueryColumnOptionType.FLOAT;
      }
      BigqueryValueConverter.convertAndSet(
          this.node, column.getName(), reader.getDouble(column), bigqueryColumnOptionType);
    }
  }

  @Override
  public void stringColumn(Column column) {
    if (reader.isNull(column)) {
      node.putNull(column.getName());
    } else {
      Optional<BigqueryColumnOption> columnOption =
          BigqueryUtil.findColumnOption(column.getName(), this.columnOptions);
      BigqueryColumnOptionType bigqueryColumnOptionType;
      BigqueryColumnOption bigqueryColumnOption = null;
      if (columnOption.isPresent() && columnOption.get().getType().isPresent()) {
        bigqueryColumnOptionType =
            BigqueryColumnOptionType.valueOf(columnOption.get().getType().get());
        bigqueryColumnOption = columnOption.get();
      } else {
        bigqueryColumnOptionType = BigqueryColumnOptionType.STRING;
      }
      BigqueryValueConverter.convertAndSet(
          this.node,
          column.getName(),
          reader.getString(column),
          bigqueryColumnOptionType,
          bigqueryColumnOption,
          this.timeParserFactory);
    }
  }

  @SuppressWarnings("deprecation") // The use of PageReader.getTimestamp(column)
  @Override
  public void timestampColumn(Column column) {
    if (reader.isNull(column)) {
      node.putNull(column.getName());
    } else {
      Optional<BigqueryColumnOption> columnOption =
          BigqueryUtil.findColumnOption(column.getName(), this.columnOptions);
      BigqueryColumnOptionType bigqueryColumnOptionType;
      BigqueryColumnOption bigqueryColumnOption = null;
      if (columnOption.isPresent() && columnOption.get().getType().isPresent()) {
        bigqueryColumnOptionType =
            BigqueryColumnOptionType.valueOf(columnOption.get().getType().get());
        bigqueryColumnOption = columnOption.get();
      } else {
        bigqueryColumnOptionType = BigqueryColumnOptionType.TIMESTAMP;
      }
      BigqueryValueConverter.convertAndSet(
          this.node,
          column.getName(),
          reader.getTimestamp(column),
          bigqueryColumnOptionType,
          bigqueryColumnOption,
          this.timeParserFactory);
    }
  }

  @SuppressWarnings("deprecation") // The use of PageReader.getJson(column)
  @Override
  public void jsonColumn(Column column) {
    if (reader.isNull(column)) {
      node.putNull(column.getName());
      return;
    }
    Value json = reader.getJson(column);
    Optional<BigqueryColumnOption> columnOption =
        BigqueryUtil.findColumnOption(column.getName(), this.columnOptions);
    String type = columnOption.flatMap(BigqueryColumnOption::getType).orElse("STRING");
    if (type.equals("RECORD") && columnOption.get().getFields().isPresent()) {
      // A field's value that can't be read goes up as it is: ruby's json_converter puts no
      // with_typecast_error around a RECORD, so the field converter's error is the record's.
      // The value is checked after its fields are converted, as ruby fails on writing the row: a
      // NUMERIC field makes a string of an infinity, and that is written.
      JsonNode converted =
          BigqueryRecordConverter.convertRecordValue(
              containsNotFinite(json) ? toJsonNode(json) : readTree(json.toJson()),
              columnOption.get().getFields().get(),
              this.timeParserFactory,
              columnOption.get().getScale());
      node.set(column.getName(), BigqueryRecordConverter.requireWritable(converted));
    } else if (type.equals("RECORD") || type.equals("JSON")) {
      // The parsed value itself, matching ruby's json_converter (which just returns the value
      // as-is for these). Passing the text straight to node.put() below would double-encode it,
      // since put() treats a String argument as a JSON string value, not as raw JSON to embed.
      requireWritable(json, 1, BigqueryRecordConverter.MAX_NESTING_WRITTEN);
      node.set(column.getName(), readTree(json.toJson()));
    } else {
      // ruby's to_json of the value alone, which no row is around: one more level is written.
      requireWritable(json, 1, BigqueryRecordConverter.MAX_NESTING_WRITTEN + 1);
      node.put(column.getName(), json.toJson());
    }
  }

  private static JsonNode readTree(String json) {
    try {
      return BigqueryUtil.getObjectMapper().readTree(json);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  // What ruby fails to write as JSON fails the row here: a NaN or an infinity anywhere in a json
  // value (JSON::GeneratorError), where Value#toJson() would make a null of it without a word,
  // and a value nested `maxNesting` deep (JSON::NestingError).
  private static void requireWritable(Value value, int depth, int maxNesting) {
    if (isNotFinite(value)) {
      throw new BigqueryTypeCastException(
          String.format("%s is not allowed in JSON", value.asFloatValue().toDouble()));
    }
    if (value.isArrayValue() || value.isMapValue()) {
      if (depth >= maxNesting) {
        throw new BigqueryTypeCastException(String.format("nesting of %d is too deep", depth));
      }
      for (Value element :
          value.isArrayValue() ? value.asArrayValue() : value.asMapValue().values()) {
        requireWritable(element, depth + 1, maxNesting);
      }
    }
  }

  private static boolean isNotFinite(Value value) {
    if (!value.isFloatValue()) {
      return false;
    }
    double number = value.asFloatValue().toDouble();
    return Double.isNaN(number) || Double.isInfinite(number);
  }

  private static boolean containsNotFinite(Value value) {
    if (value.isArrayValue()) {
      for (Value element : value.asArrayValue()) {
        if (containsNotFinite(element)) {
          return true;
        }
      }
      return false;
    }
    if (value.isMapValue()) {
      for (Value element : value.asMapValue().values()) {
        if (containsNotFinite(element)) {
          return true;
        }
      }
      return false;
    }
    return isNotFinite(value);
  }

  // The tree Value#toJson() would be read as, but for a NaN and an infinity, which are kept: only
  // a value that holds one is read this way.
  private static JsonNode toJsonNode(Value value) {
    if (value.isArrayValue()) {
      ArrayNode array = BigqueryUtil.getObjectMapper().createArrayNode();
      for (Value element : value.asArrayValue()) {
        array.add(toJsonNode(element));
      }
      return array;
    }
    if (value.isMapValue()) {
      ObjectNode object = BigqueryUtil.getObjectMapper().createObjectNode();
      for (Map.Entry<Value, Value> entry : value.asMapValue().entrySet()) {
        // The key as toJson() writes it, whatever kind of value it is.
        Value keyAlone = ValueFactory.newMap(entry.getKey(), ValueFactory.newNil());
        object.set(readTree(keyAlone.toJson()).fieldNames().next(), toJsonNode(entry.getValue()));
      }
      return object;
    }
    if (isNotFinite(value)) {
      return BigqueryUtil.getObjectMapper()
          .getNodeFactory()
          .numberNode(value.asFloatValue().toDouble());
    }
    return readTree(value.toJson());
  }
}
