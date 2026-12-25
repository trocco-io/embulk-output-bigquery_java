package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.BigqueryFieldOption;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

public class BigqueryRecordConverter {

  // `scale` is the RECORD column's, which every NUMERIC field in it is rounded to, at any depth:
  // ruby hands the column's scale down to its fields' converters.
  public static JsonNode convertRecordValue(
      JsonNode data,
      List<BigqueryFieldOption> fields,
      RubyCompatibleTimeParserFactory timeParserFactory,
      int scale) {
    if (data == null || data.isNull()) {
      return data;
    }
    if (data.isArray()) {
      ArrayNode arrayNode = BigqueryUtil.getObjectMapper().createArrayNode();
      for (JsonNode element : data) {
        arrayNode.add(convertRecordValue(element, fields, timeParserFactory, scale));
      }
      return arrayNode;
    }
    if (!data.isObject()) {
      return data;
    }

    ObjectNode result = ((ObjectNode) data).deepCopy();
    for (BigqueryFieldOption field : fields) {
      String fieldName = field.getName();
      if (!result.has(fieldName) || result.get(fieldName).isNull()) {
        continue;
      }
      JsonNode value = result.get(fieldName);
      // The type as the visitors take it, once for the field rather than for each value.
      String type = field.getType().toUpperCase(Locale.ROOT);
      boolean repeated = field.getMode().equalsIgnoreCase("REPEATED");
      if (type.equals("RECORD")) {
        // A nested record, with or without fields of its own to convert.
        Function<JsonNode, JsonNode> record =
            field.getFields().isPresent()
                ? each ->
                    convertRecordValue(each, field.getFields().get(), timeParserFactory, scale)
                : Function.identity();
        result.set(fieldName, repeated ? mapRepeated(value, type, record) : record.apply(value));
        continue;
      }
      // The parser a time field is read with, looked up once for the field, not once for each
      // element of a REPEATED one; null for a field of any other type.
      BigqueryColumnOptionType timeType = timeTypeOf(type);
      RubyCompatibleTimeParser parser =
          timeType == null ? null : timeParserFactory.parserFor(field, timeType);
      Function<JsonNode, JsonNode> convert =
          each -> convertFieldValue(each, type, timeType, parser, scale);
      result.set(fieldName, repeated ? mapRepeated(value, type, convert) : convert.apply(value));
    }
    return result;
  }

  // The value of a REPEATED field, as ruby's `val.map` makes it: each element of an array
  // converted. An object has a `map` in ruby too, over its [key, value] pairs, so {} is [] and
  // {"a":1} is converted as [["a",1]]. Anything else has none, which is a type-cast error.
  private static ArrayNode mapRepeated(
      JsonNode value, String type, Function<JsonNode, JsonNode> convert) {
    ArrayNode converted = BigqueryUtil.getObjectMapper().createArrayNode();
    if (value.isArray()) {
      for (JsonNode element : value) {
        converted.add(convert.apply(element));
      }
    } else if (value.isObject()) {
      Iterator<Map.Entry<String, JsonNode>> entries = value.fields();
      while (entries.hasNext()) {
        Map.Entry<String, JsonNode> entry = entries.next();
        ArrayNode pair = BigqueryUtil.getObjectMapper().createArrayNode();
        pair.add(entry.getKey());
        pair.add(entry.getValue());
        converted.add(convert.apply(pair));
      }
    } else {
      throw new BigqueryTypeCastException(
          String.format("%s cannot be converted to a REPEATED %s", value, type));
    }
    return converted;
  }

  // ruby writes a row of no more than this many objects and arrays one inside another, the row
  // itself being the first: a value may hold one less.
  public static final int MAX_NESTING_WRITTEN = 100;

  // What ruby fails to write as JSON fails the row here. That is a NaN or an infinity anywhere in
  // the value (JSON::GeneratorError): a number too large for a double is read as an infinity
  // ("1e400"), and would be written as a bare `Infinity`. And it is a value nested too deep
  // (JSON::NestingError).
  public static JsonNode requireWritable(JsonNode value) {
    requireWritable(value, 1);
    return value;
  }

  private static void requireWritable(JsonNode value, int depth) {
    if ((value.isDouble() || value.isFloat()) && !isFinite(value.doubleValue())) {
      throw new BigqueryTypeCastException(String.format("%s is not allowed in JSON", value));
    }
    if (value.isContainerNode()) {
      if (depth >= MAX_NESTING_WRITTEN) {
        throw new BigqueryTypeCastException(String.format("nesting of %d is too deep", depth));
      }
      for (JsonNode element : value) {
        requireWritable(element, depth + 1);
      }
    }
  }

  private static boolean isFinite(double value) {
    return !Double.isNaN(value) && !Double.isInfinite(value);
  }

  // The type of a time field, or null for any other.
  private static BigqueryColumnOptionType timeTypeOf(String type) {
    switch (type) {
      case "TIMESTAMP":
      case "DATETIME":
      case "DATE":
        return BigqueryColumnOptionType.valueOf(type);
      default:
        return null;
    }
  }

  // A field's value other than a RECORD's: `type` upper-cased, and for a time field its
  // `timeType` and `parser` (null for any other).
  private static JsonNode convertFieldValue(
      JsonNode value,
      String type,
      BigqueryColumnOptionType timeType,
      RubyCompatibleTimeParser parser,
      int scale) {
    if (value == null || value.isNull()) {
      return value;
    }

    switch (type) {
      case "STRING":
      case "JSON":
        return value;
      case "NUMERIC":
        return convertToNumeric(value, scale);
      case "BOOLEAN":
        return convertToBoolean(value);
      case "INTEGER":
        return convertToInteger(value);
      case "FLOAT":
        return convertToFloat(value);
      case "TIMESTAMP":
      case "DATETIME":
      case "DATE":
        // Only where the value is read at all, see RubyCompatibleTimeParser#reads(): a TIMESTAMP
        // or DATETIME with no timestamp_format is left as it is, a number included (ruby: `val`).
        if (!parser.reads(timeType)) {
          return value;
        }
        // A string only, as ruby's Time.parse and Time.strptime take: a number, a boolean or an
        // object is a TypeError there, i.e. a type-cast error (asText() would read a number as
        // its digits, and an object as "").
        if (!value.isTextual()) {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to %s", value, type));
        }
        // The same reading as a string column's: ruby converts a nested field with the same
        // string_converter. A value the pattern doesn't read is a BigqueryTypeCastException, as
        // for the other nested types (ruby: with_typecast_error in the field's converter, which
        // the RECORD's own one then reports for the whole record).
        String converted = BigqueryStringConverter.convertTime(value.asText(), timeType, parser);
        return BigqueryUtil.getObjectMapper().getNodeFactory().textNode(converted);
      default:
        throw new BigqueryNotSupportedTypeException(
            String.format("Unsupported field type: %s", type));
    }
  }

  // A boolean as it is, and the strings "true" and "false" exactly, as ruby compares the value
  // with them: no other case, and nothing else.
  private static JsonNode convertToBoolean(JsonNode value) {
    if (value.isBoolean()) {
      return value;
    }
    if (value.isTextual() && value.asText().equals("true")) {
      return BigqueryUtil.getObjectMapper().getNodeFactory().booleanNode(true);
    }
    if (value.isTextual() && value.asText().equals("false")) {
      return BigqueryUtil.getObjectMapper().getNodeFactory().booleanNode(false);
    }
    throw new BigqueryTypeCastException(String.format("%s cannot be converted to BOOLEAN", value));
  }

  // ruby's Integer(val) of the value as the JSON has it: an integer as it is, a number with a
  // fraction without it, a string as RubyNumber reads it. Nothing else, a boolean or an object.
  private static JsonNode convertToInteger(JsonNode value) {
    if (value.isIntegralNumber()) {
      return value;
    }
    if (value.isNumber()) {
      try {
        return BigqueryStringConverter.integerNode(RubyNumber.integer(value.doubleValue()));
      } catch (NumberFormatException e) {
        throw new BigqueryTypeCastException(
            String.format("%s cannot be converted to INTEGER", value));
      }
    }
    if (value.isTextual()) {
      return BigqueryStringConverter.toIntegerNode(value.asText());
    }
    throw new BigqueryTypeCastException(String.format("%s cannot be converted to INTEGER", value));
  }

  // ruby's Float(val), likewise: an integer becomes the Float nearest to it.
  private static JsonNode convertToFloat(JsonNode value) {
    if (value.isFloatingPointNumber()) {
      // A number too large in the JSON is an infinity already, 1e400.
      if (Double.isInfinite(value.doubleValue())) {
        throw new BigqueryTypeCastException(
            String.format("%s cannot be converted to FLOAT", value));
      }
      return value;
    }
    if (value.isNumber()) {
      return BigqueryStringConverter.floatNode(RubyNumber.toFloat(value.bigIntegerValue()), value);
    }
    if (value.isTextual()) {
      return BigqueryStringConverter.toFloatNode(value.asText());
    }
    throw new BigqueryTypeCastException(String.format("%s cannot be converted to FLOAT", value));
  }

  // ruby's BigDecimal(val.to_s) of the value as the JSON has it, rounded as a string column's
  // is: a string as RubyDecimal reads it, an integer as it is, and a number with a fraction or
  // an exponent by the digits ruby writes a Float with. Anything else, a boolean, an object or
  // an array, is 0 there, its to_s beginning with no number: here too.
  private static JsonNode convertToNumeric(JsonNode value, int scale) {
    if (value.isTextual()) {
      return BigqueryStringConverter.toNumericNode(value.asText(), scale);
    }
    if (value.isIntegralNumber()) {
      return BigqueryStringConverter.numericNode(
          RubyDecimal.of(new BigDecimal(value.bigIntegerValue())), scale);
    }
    if (value.isNumber()) {
      return BigqueryStringConverter.numericNode(RubyDecimal.of(value.doubleValue()), scale);
    }
    return BigqueryStringConverter.numericNode(RubyDecimal.of(BigDecimal.ZERO), scale);
  }
}
