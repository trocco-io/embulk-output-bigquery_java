package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.time.format.DateTimeParseException;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

public class BigqueryStringConverter {
  public static void convertAndSet(
      ObjectNode node,
      String name,
      String src,
      BigqueryColumnOptionType bigqueryColumnOptionType,
      BigqueryColumnOption columnOption,
      PluginTask task) {
    switch (bigqueryColumnOptionType) {
      case BOOLEAN:
        if (src == null) {
          node.putNull(name);
        } else if (src.toLowerCase().equals("true")) {
          node.put(name, true);
        } else if (src.toLowerCase().equals("false")) {
          node.put(name, false);
        } else {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to BOOLEAN", src));
        }
        break;
      case INTEGER:
        int intVal;
        try {
          intVal = Integer.parseInt(src);
        } catch (NumberFormatException e) {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to INTEGER", src));
        }
        node.put(name, intVal);
        break;
      case FLOAT:
        float floatVal;
        try {
          floatVal = Float.parseFloat(src);
        } catch (NumberFormatException e) {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to FLOAT", src));
        }
        node.put(name, floatVal);
        break;
      case STRING:
        node.put(name, src);
        break;
        // TIMESTAMP, DATETIME and DATE read the input as ruby does (see RubyCompatibleTimeParser):
        // the wall
        // clock as written, with an offset in the input swapped for `timezone` rather than applied.
      case TIMESTAMP:
      case DATETIME:
      case DATE:
        {
          if (src == null) {
            node.putNull(name);
            break;
          }
          String pattern = columnOption.getTimestampFormat().orElse(null);
          String timezone = columnOption.getTimezone().orElse(task.getDefaultTimezone());
          String converted;
          try {
            converted =
                RubyCompatibleTimeParser.convert(src, bigqueryColumnOptionType, pattern, timezone);
          } catch (DateTimeParseException e) {
            // A value the pattern doesn't read (ruby: with_typecast_error). Anything else is
            // about the pattern or the timezone, and goes up as the configuration error it is.
            throw new BigqueryTypeCastException(
                String.format(
                    "%s cannot be converted to %s: %s",
                    src, bigqueryColumnOptionType, e.getMessage()));
          }
          // Null: no timestamp_format, and users must care of BQ format by themselves.
          node.put(name, converted == null ? src : converted);
          break;
        }
      case RECORD:
        if (src == null) {
          node.putNull(name);
        } else {
          try {
            JsonNode parsed = BigqueryUtil.getObjectMapper().readTree(src);
            if (columnOption != null && columnOption.getFields().isPresent() && task != null) {
              parsed =
                  BigqueryRecordConverter.convertRecordValue(
                      parsed, columnOption.getFields().get(), task);
            }
            node.set(name, parsed);
          } catch (Exception e) {
            throw new BigqueryTypeCastException(
                String.format("%s cannot be converted to RECORD: %s", src, e.getMessage()));
          }
        }
        break;
      case NUMERIC:
        // Default value: 9, BigQuery NUMERIC type has a maximum scale of 9
        int scale = columnOption != null ? columnOption.getScale() : 9;
        node.put(name, new BigDecimal(src).setScale(scale, BigDecimal.ROUND_CEILING));
        break;
      default:
        throw new BigqueryNotSupportedTypeException("Invalid data convert for String");
    }
  }
}
