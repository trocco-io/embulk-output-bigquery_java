package org.embulk.output.bigquery_java.visitor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.BigqueryValueConverter;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.converter.BigqueryRecordConverter;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.spi.Column;
import org.embulk.spi.PageReader;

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
    } else {
      String jsonStr = reader.getJson(column).toJson();
      Optional<BigqueryColumnOption> columnOption =
          BigqueryUtil.findColumnOption(column.getName(), this.columnOptions);
      if (columnOption.isPresent()
          && columnOption.get().getType().isPresent()
          && columnOption.get().getType().get().equals("RECORD")
          && columnOption.get().getFields().isPresent()) {
        JsonNode parsed;
        try {
          parsed = BigqueryUtil.getObjectMapper().readTree(jsonStr);
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
        // A field's value that can't be read goes up as it is: ruby's json_converter puts no
        // with_typecast_error around a RECORD, so the field converter's error is the record's.
        node.set(
            column.getName(),
            BigqueryRecordConverter.convertRecordValue(
                parsed,
                columnOption.get().getFields().get(),
                this.timeParserFactory,
                columnOption.get().getScale()));
      } else if (columnOption.isPresent()
          && columnOption.get().getType().isPresent()
          && columnOption.get().getType().get().equals("JSON")) {
        // JSON->JSON: set the parsed value itself, matching ruby's json_converter (which just
        // returns the value as-is for type: JSON). Passing jsonStr straight to node.put() below
        // would double-encode it, since put() treats a String argument as a JSON string value,
        // not as raw JSON to embed.
        try {
          node.set(column.getName(), BigqueryUtil.getObjectMapper().readTree(jsonStr));
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      } else {
        node.put(column.getName(), jsonStr);
      }
    }
  }
}
