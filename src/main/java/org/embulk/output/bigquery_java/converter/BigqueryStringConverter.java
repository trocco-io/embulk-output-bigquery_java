package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.BigIntegerNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.format.DateTimeParseException;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.converter.time.TimeOptionException;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

public class BigqueryStringConverter {
  private static final int DEFAULT_SCALE = 9;

  public static void convertAndSet(
      ObjectNode node,
      String name,
      String src,
      BigqueryColumnOptionType bigqueryColumnOptionType,
      BigqueryColumnOption columnOption,
      RubyCompatibleTimeParserFactory timeParserFactory) {
    switch (bigqueryColumnOptionType) {
      case BOOLEAN:
        // "true" and "false" as they are, in lower case, and nothing else: ruby compares the
        // value with the two.
        if (src == null) {
          node.putNull(name);
        } else if (src.equals("true")) {
          node.put(name, true);
        } else if (src.equals("false")) {
          node.put(name, false);
        } else {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to BOOLEAN", src));
        }
        break;
      case INTEGER:
        // As ruby's Integer() reads it (see RubyNumber), of any size: one that an INTEGER can't
        // hold is for BigQuery to refuse, as it is with ruby.
        if (src == null) {
          node.putNull(name);
        } else {
          node.set(name, toIntegerNode(src));
        }
        break;
      case FLOAT:
        // As ruby's Float() reads it (see RubyNumber).
        if (src == null) {
          node.putNull(name);
        } else {
          node.set(name, toFloatNode(src));
        }
        break;
      case STRING:
        node.put(name, src);
        break;
      case TIMESTAMP:
      case DATETIME:
      case DATE:
        {
          // Read as ruby does (see RubyCompatibleTimeParser): the wall clock as written, with
          // an offset in the input swapped for `timezone` rather than applied.
          if (src == null) {
            node.putNull(name);
            break;
          }
          String converted =
              convertTime(
                  src,
                  bigqueryColumnOptionType,
                  timeParserFactory.parserFor(columnOption, bigqueryColumnOptionType));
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
            if (columnOption != null && columnOption.getFields().isPresent()) {
              parsed =
                  BigqueryRecordConverter.convertRecordValue(
                      parsed,
                      columnOption.getFields().get(),
                      timeParserFactory,
                      scaleOf(columnOption));
            }
            node.set(name, parsed);
          } catch (TimeOptionException e) {
            // A nested field's parser that can't be built (its timezone or pattern): the
            // configuration error it is, not a value's, as convertTime() promises.
            throw e;
          } catch (Exception e) {
            throw new BigqueryTypeCastException(
                String.format("%s cannot be converted to RECORD: %s", src, e.getMessage()));
          }
        }
        break;
      case NUMERIC:
        // As ruby's BigDecimal() reads it (see RubyDecimal), which refuses no text, and rounded
        // up to `scale` digits after the point.
        if (src == null) {
          node.putNull(name);
        } else {
          node.set(name, toNumericNode(src, scaleOf(columnOption)));
        }
        break;
      default:
        throw new BigqueryNotSupportedTypeException("Invalid data convert for String");
    }
  }

  // The reading of a string as `type`, TIMESTAMP, DATETIME or DATE, with the option's parser (its
  // timestamp_format and timezone, RubyCompatibleTimeParserFactory.parserFor()): ruby's
  // string_converter,
  // which a field nested in a RECORD goes through too (BigqueryRecordConverter). Null when the
  // value is to be left as it is, a TIMESTAMP or DATETIME with no timestamp_format to read it
  // with. A value the pattern doesn't read is a BigqueryTypeCastException (ruby:
  // with_typecast_error); anything else is about the pattern or the timezone, and goes up as
  // the configuration error it is.
  static String convertTime(
      String src, BigqueryColumnOptionType type, RubyCompatibleTimeParser parser) {
    try {
      return parser.convert(src, type);
    } catch (DateTimeParseException e) {
      throw new BigqueryTypeCastException(
          String.format("%s cannot be converted to %s: %s", src, type, e.getMessage()));
    }
  }

  // ruby's string_converter for an INTEGER, which a field nested in a RECORD goes through too
  // (BigqueryRecordConverter).
  static JsonNode toIntegerNode(String src) {
    try {
      return integerNode(RubyNumber.integer(src));
    } catch (NumberFormatException e) {
      throw new BigqueryTypeCastException(String.format("%s cannot be converted to INTEGER", src));
    }
  }

  // BigIntegerNode.valueOf(), not the factory: the factory method returns another type in a later
  // Jackson, and code compiled with this one would not link there.
  static JsonNode integerNode(BigInteger value) {
    JsonNodeFactory factory = BigqueryUtil.getObjectMapper().getNodeFactory();
    return value.bitLength() < Long.SIZE
        ? factory.numberNode(value.longValue())
        : BigIntegerNode.valueOf(value);
  }

  // ruby's string_converter for a FLOAT, likewise.
  static JsonNode toFloatNode(String src) {
    try {
      return floatNode(RubyNumber.toFloat(src), src);
    } catch (NumberFormatException e) {
      throw new BigqueryTypeCastException(String.format("%s cannot be converted to FLOAT", src));
    }
  }

  // An infinity has no JSON: ruby reads a text too large as one and then fails to write the row.
  // Refused here as a value that can't be converted.
  static JsonNode floatNode(double value, Object src) {
    if (Double.isInfinite(value)) {
      throw new BigqueryTypeCastException(String.format("%s cannot be converted to FLOAT", src));
    }
    return BigqueryUtil.getObjectMapper().getNodeFactory().numberNode(value);
  }

  // The scale a NUMERIC is rounded to. 9 with no option: BigQuery's NUMERIC has a scale of 9.
  static int scaleOf(BigqueryColumnOption columnOption) {
    return columnOption != null ? columnOption.getScale() : DEFAULT_SCALE;
  }

  // ruby's string_converter for a NUMERIC, which a field nested in a RECORD goes through too
  // (BigqueryRecordConverter).
  static JsonNode toNumericNode(String src, int scale) {
    return numericNode(RubyDecimal.parse(src), scale);
  }

  // The number rounded up to `scale` digits after the point, and written with no zero at its
  // end, "1.5" and "1E+2": as the Jackson this ships with always wrote it (a later one keeps the
  // zeros, so they are stripped here), and as ruby does, in a string. A NaN and an infinity are
  // the strings ruby writes, "NaN" and "Infinity", for BigQuery to refuse.
  static JsonNode numericNode(RubyDecimal decimal, int scale) {
    RubyDecimal rounded = decimal.roundCeiling(scale);
    if (!rounded.isFinite()) {
      return TextNode.valueOf(rounded.toString());
    }
    return DecimalNode.valueOf(withoutTrailingZeros(rounded.value()));
  }

  // BigDecimal can't strip the zeros of a number at the end of its exponent's range
  // ("100e2147483647"), which it can still hold: that one is written with them.
  private static BigDecimal withoutTrailingZeros(BigDecimal value) {
    if (value.signum() == 0) {
      return BigDecimal.ZERO;
    }
    try {
      return value.stripTrailingZeros();
    } catch (ArithmeticException e) {
      return value;
    }
  }
}
